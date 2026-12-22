package io.github.khopland.varde.bench;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntConsumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.workflow.ChildOptions;
import io.github.khopland.varde.workflow.OnParentCancel;
import io.github.khopland.varde.workflow.StartOptions;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowObserver;
import io.github.khopland.varde.workflow.WorkflowSpec;
import tools.jackson.databind.json.JsonMapper;

/**
 * Database cost and throughput per workflow run, for the shapes workflows usually have: one step, five steps, ten steps
 * with results of 2 kB, the order flow of the docs, a signal, a sleep, a child and a fan-out. The steps do nothing, so
 * everything measured is the engine. Each phase starts its runs from a node that processes nothing ({@code push}), then
 * drains them with one worker on the default options ({@code drain}).
 *
 * <p>It uses only API that has been stable, so {@code scripts/bench-ab.sh --scenario=workflow} can compile it against
 * an older varde-workflow.
 */
final class WorkflowScenario {

    record Order(String id, int cents) {}
    record Stage(String name) {}
    record Approval(boolean ok) {}
    record Line(UUID product, String name, int cents) {}
    record Invoice(String number, List<Line> lines) {}

    interface Single extends WorkflowSpec<String, String> {}
    interface Steps extends WorkflowSpec<String, String> {}
    interface Documents extends WorkflowSpec<String, String> {}
    interface OrderFlow extends WorkflowSpec<Order, String> {}
    interface Signalled extends WorkflowSpec<String, String> {}
    interface Sleeper extends WorkflowSpec<String, String> {}
    interface Parent extends WorkflowSpec<String, String> {}
    interface Child extends WorkflowSpec<String, String> {}
    interface Gatherer extends WorkflowSpec<Integer, String> {}
    interface Fanout extends WorkflowSpec<Integer, String> {}
    interface Shipping extends TopicSpec<String> {}

    /** Starts one run; {@code i} is unique within the phase. */
    @FunctionalInterface
    private interface Starter {
        void start(VardeWorkflows client, int i);
    }

    /** A phase of the scenario: how many runs of which workflow. */
    private record Shape(String name, String workflow, int runs, Starter starter) {}

    /** Up to 0.2 a parent never woke when its child finished before the parent had parked, so give it time. */
    private static final ChildOptions LATER =
        new ChildOptions(null, OnParentCancel.PROPAGATE, new StartOptions(Duration.ofMillis(500), null, null));
    private static final int CLIENT_THREADS = 8;
    private static final Duration STALLED = Duration.ofSeconds(20);

    private WorkflowScenario() {}

    private static List<Shape> shapes(int runs) {
        return List.of(
            new Shape("single", "single", runs, (c, i) -> c.start(Single.class, "k-" + i, "x")),
            new Shape("steps", "steps", runs / 2, (c, i) -> c.start(Steps.class, "k-" + i, "x")),
            new Shape("documents", "documents", runs / 8, (c, i) -> c.start(Documents.class, "k-" + i, "x")),
            new Shape("order", "order-flow", runs / 2,
                (c, i) -> c.start(OrderFlow.class, "o-" + i, new Order("o-" + i, 100 + i))),
            new Shape("signal", "signalled", runs / 2, (c, i) -> c.start(Signalled.class, "k-" + i, "x")),
            new Shape("sleep", "sleeper", runs / 2, (c, i) -> c.start(Sleeper.class, "k-" + i, "x")),
            new Shape("child", "parent", runs / 4, (c, i) -> c.start(Parent.class, "k-" + i, "x")),
            new Shape("children-50", "gatherer", Math.max(10, runs / 200), (c, i) -> c.start(Gatherer.class, "k-" + i, 50)),
            new Shape("fanout-50", "fanout", Math.max(10, runs / 40), (c, i) -> c.start(Fanout.class, "small-" + i, 50)),
            new Shape("fanout-1000", "fanout", Math.max(4, runs / 400),
                (c, i) -> c.start(Fanout.class, "large-" + i, 1_000)));
    }

    /** Runs all phases, or the ones that {@code --phases=<name,...>} names. */
    static CostScenario.Result run(VardeBenchmark.Config cfg) throws Exception {
        Set<String> only = cfg.args().stream().filter(arg -> arg.startsWith("--phases="))
            .flatMap(arg -> Arrays.stream(BenchArgs.value(arg).split(","))).collect(Collectors.toSet());
        List<String> notes = Collections.synchronizedList(new ArrayList<>());
        CostScenario.Options opt = CostScenario.Options.of(cfg.tasks(), Claiming.DEFAULT);
        int runs = cfg.tasks();
        try (BenchDb db = BenchDb.open(cfg)) {
            VardeWorkflows client = VardeWorkflows.of(handlers());
            Varde.Builder builder = Varde.builder(db.dataSource())
                .nodeName("bench-workflow-client")
                .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
                .listenNotifications(false)
                .processingEnabled(false);
            builder.configure(client);
            Varde producer = builder.build();
            producer.start();
            try (Connection conn = db.raw().getConnection(); Statement st = conn.createStatement()) {
                st.execute("/*bench*/ DROP TABLE IF EXISTS public.bench_paid");
                st.execute("/*bench*/ CREATE TABLE public.bench_paid (order_id text PRIMARY KEY, cents int NOT NULL)");
            }
            try {
                CostProbe probe = new CostProbe(db, notes);
                probe.checkpoint(notes);
                List<CostScenario.Phase> phases = new ArrayList<>();
                // Warm-up: JIT, prepared statements and the catalog caches, on both nodes
                phase("warmup", "single", Math.max(200, runs / 4), db, probe, client,
                    (c, i) -> c.start(Single.class, "warm-" + i, "x"), notes);
                for (Shape shape : shapes(runs)) {
                    if (only.isEmpty() || only.contains(shape.name())) {
                        phases.add(phase(shape.name(), shape.workflow(), shape.runs(), db, probe, client, shape.starter(),
                            notes));
                    }
                }
                Map<String, Double> metrics = CostScenario.flatten(phases);
                for (CostScenario.Phase p : phases) {
                    metrics.put(p.name() + ".push.perSec", p.pushed() / p.pushSeconds());
                    metrics.put(p.name() + ".drain.perSec", p.executed() / p.drainSeconds());
                }
                return new CostScenario.Result("workflow", opt, probe.walinspectAvailable(), probe.statementsAvailable(),
                    metrics, List.copyOf(phases), List.copyOf(notes));
            } finally {
                producer.close();
            }
        }
    }

    static void printRates(CostScenario.Result result) {
        System.out.printf(Locale.ROOT, "%-18s %10s %10s%n", "Runs per second", "start", "run");
        for (CostScenario.Phase p : result.phases()) {
            System.out.printf(Locale.ROOT, "%-18s %10.0f %10.0f%n", p.name(), p.pushed() / p.pushSeconds(),
                p.executed() / p.drainSeconds());
        }
        System.out.println();
    }

    private static CostScenario.Phase phase(
        String name, String workflow, int runs, BenchDb db, CostProbe probe, VardeWorkflows client, Starter starter,
        List<String> notes
    ) throws Exception {
        CostProbe.Mark beforeStart = probe.mark();
        long t0 = System.nanoTime();
        parallel(runs, i -> starter.start(client, i));
        double startSeconds = (System.nanoTime() - t0) / 1e9;
        CostProbe.Mark afterStart = probe.mark();

        AtomicLong completed = new AtomicLong();
        AtomicLong parked = new AtomicLong();
        VardeWorkflows flows = VardeWorkflows.builder().observer(new WorkflowObserver() {
            @Override
            public void onActivationCompleted(String wf, UUID run, long activation, ActivationOutcome outcome, long nanos) {
                if (wf.equals(workflow)) {
                    switch (outcome) {
                        case COMPLETED -> completed.incrementAndGet();
                        case PARKED -> parked.incrementAndGet();
                        default -> { }
                    }
                }
            }
        }).build();
        for (WorkflowHandler<?, ?> handler : handlers()) {
            flows.register(handler);
        }
        Varde.Builder builder = Varde.builder(db.dataSource())
            .nodeName("bench-workflow-" + name)
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .migrateSchema(false)
            .heartbeatInterval(Duration.ofSeconds(30))
            .nodeLease(Duration.ofSeconds(90))
            .internalTopic(InternalTopic.producerOnly("shipping", TypeRef.of(String.class), TopicOptions.defaults()));
        builder.configure(flows);
        Varde worker = builder.build();
        CostProbe.Mark beforeDrain = probe.mark();
        long t1 = System.nanoTime();
        double seconds;
        worker.start();
        try {
            if (workflow.equals("signalled")) {
                await(name, parked, runs, notes);
                parallel(runs, i -> client.signal(Signalled.class, "k-" + i, Approval.class, new Approval(true), null));
            }
            seconds = (await(name, completed, runs, notes) - t1) / 1e9;
        } finally {
            worker.close();
        }
        CostProbe.Mark afterDrain = probe.mark();
        return new CostScenario.Phase(name, runs, runs, completed.get(), startSeconds, seconds,
            probe.cost(beforeStart, afterStart, runs), probe.cost(beforeDrain, afterDrain, runs));
    }

    private static void parallel(int count, IntConsumer action) throws Exception {
        try (ExecutorService exec = Executors.newFixedThreadPool(CLIENT_THREADS)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < CLIENT_THREADS; t++) {
                int first = t;
                futures.add(exec.submit(() -> {
                    for (int i = first; i < count; i += CLIENT_THREADS) {
                        action.accept(i);
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
        }
    }

    /**
     * Waits until {@code counter} reaches {@code expected}, and returns when it did. If it stops before, the engine has lost
     * a wake-up, as it did up to 0.2: that goes into the notes, and the rates are for the runs that did complete.
     */
    private static long await(String phase, AtomicLong counter, long expected, List<String> notes) throws InterruptedException {
        long seen = -1;
        long movedAt = System.nanoTime();
        for (long now = counter.get(); seen < expected; now = counter.get()) {
            if (now != seen) {
                seen = now;
                movedAt = System.nanoTime();
            } else if (System.nanoTime() - movedAt > STALLED.toNanos()) {
                notes.add("Phase " + phase + " stopped at " + now + " of " + expected + " runs");
                break;
            }
            Thread.sleep(1);
        }
        return movedAt;
    }

    private static List<String> items(Workflow.Run<Integer> run) {
        return IntStream.range(0, run.input() == null ? 0 : run.input()).mapToObj(i -> "item-" + i).toList();
    }

    /** About 2 kB of JSON, with ids that compress badly. */
    private static Invoice invoice(String seed) {
        return new Invoice(seed, IntStream.range(0, 24).mapToObj(i ->
            new Line(UUID.nameUUIDFromBytes((seed + i).getBytes(StandardCharsets.UTF_8)), "product " + i, 100 * i)).toList());
    }

    private static WorkflowHandler<?, ?>[] handlers() {
        return new WorkflowHandler<?, ?>[] {
            Workflow.forSpec(Single.class)
                .step("one", String.class, (run, _) -> "done")
                .returns(String.class),
            Workflow.forSpec(Steps.class)
                .step("a", String.class, (run, _) -> "a")
                .step("b", String.class, (run, _) -> "b")
                .step("c", String.class, (run, _) -> "c")
                .step("d", String.class, (run, _) -> "d")
                .step("e", String.class, (run, _) -> "e")
                .returns(String.class),
            Workflow.forSpec(Documents.class)
                .apply(b -> IntStream.range(0, 10).forEach(i ->
                    b.step("s" + i, Workflow.Key.of("s" + i, Invoice.class), (run, _) -> invoice(run.idempotencyKey()))))
                .returns((run, _) -> "done"),
            Workflow.forSpec(OrderFlow.class)
                .publish(new Stage("RESERVING"))
                .stepBatch("reserve", String.class, (runs, _) -> {
                    Map<UUID, String> out = new HashMap<>();
                    for (Workflow.Run<Order> run : runs) {
                        out.put(run.id(), "res-" + run.businessKey());
                    }
                    return out;
                })
                .step("charge", String.class, (run, _) -> "charge-" + run.businessKey())
                .sameKey("ship", Shipping.class, (run, _) -> run.businessKey())
                .transactBatchVoid("mark-paid", (conn, runs, _) -> {
                    try (PreparedStatement ps = conn.prepareStatement(
                        "INSERT INTO public.bench_paid (order_id, cents) SELECT * FROM unnest(?::text[], ?::int[])")) {
                        ps.setArray(1, conn.createArrayOf("text",
                            runs.stream().map(Workflow.Run::businessKey).toArray()));
                        ps.setArray(2, conn.createArrayOf("int",
                            runs.stream().map(run -> run.input() == null ? 0 : run.input().cents()).toArray()));
                        ps.executeUpdate();
                    }
                })
                .publish(new Stage("DONE"))
                .returns(String.class),
            Workflow.forSpec(Signalled.class)
                .step("ask", String.class, (run, _) -> "asked")
                .await("approval", Approval.class)
                .returns((run, ctx) -> String.valueOf(ctx.require(run, Approval.class).ok())),
            Workflow.forSpec(Sleeper.class)
                .step("before", String.class, (run, _) -> "before")
                .sleep("nap", Duration.ofMillis(300))
                .step("after", String.class, (run, _) -> "after")
                .returns(String.class),
            Workflow.forSpec(Parent.class)
                .child("call", Child.class, LATER, (run, _) -> run.input())
                .returns(String.class),
            Workflow.forSpec(Child.class)
                .step("work", String.class, (run, _) -> "worked")
                .returns(String.class),
            Workflow.forSpec(Gatherer.class)
                .forEachParallel("all", (run, _) -> items(run), String.class, b -> b.child("call", Child.class, LATER,
                    (run, ctx) -> ctx.require(run, String.class)))
                .returns((run, _) -> "done"),
            Workflow.forSpec(Fanout.class)
                .forEachParallel("items", (run, _) -> items(run), String.class,
                    b -> b.step("work", Workflow.Key.of("out", String.class), (run, ctx) -> ctx.require(run, String.class)))
                .returns((run, _) -> "done")
        };
    }
}
