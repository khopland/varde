package io.github.khopland.varde.bench.lab;

import io.github.khopland.varde.SchemaMigrator;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.workflow.VardeWorkflows;

import org.jspecify.annotations.Nullable;

/**
 * Runs nodes in processes of their own on a Postgres, breaks things at random, and then checks that every task and workflow
 * step took effect exactly once and in order, and that every node works again:
 *
 * <pre>
 *   java -cp varde-bench/target/varde-bench.jar io.github.khopland.varde.bench.lab.FailureLab --duration=5m --nodes=3 --seed=1
 * </pre>
 *
 * <p>Nodes get killed, stopped and frozen; their network goes silent, becomes slow, cuts connections and loses answers, or
 * only the connection that listens does; something else takes every connection of their pool; their clock is set hours off;
 * and Postgres crashes. Faults of different nodes and of Postgres overlap. {@code --faults=<kinds>} breaks only these things,
 * by the names in {@link Kind}. {@code --other-version=<jars>} runs every second node with other versions of the modules, as
 * during a rolling deploy. {@code --pooler=pgbouncer} puts that program between the nodes and Postgres, in transaction mode.
 *
 * <p>{@code --standby=async} or {@code --standby=sync} gives Postgres a standby that takes over at times. The lab and the nodes
 * write down what they were told is committed. None of it may be gone, except what an asynchronous standby had not received.
 */
public final class FailureLab {

    private static final int LANES = 20;
    private static final int TENANTS = 6;
    /** Within this time after the last fault, every node has to work again. HikariCP alone may wait for 5 seconds to connect. */
    private static final Duration SETTLE = Duration.ofSeconds(20);
    private static final Duration DRAIN = Duration.ofMinutes(2);

    /** What can break. */
    enum Kind {
        KILLED, STOPPED, FROZEN, NETWORK_SILENT, NETWORK_SLOW, NETWORK_CUT, ANSWERS_LOST, LISTEN_SILENT, LISTEN_CUT, POOL_TAKEN,
        CLOCK_SET, POSTGRES_CRASHED, POSTGRES_FAILED_OVER;

        static Kind of(String name) {
            return valueOf(name.strip().replace(' ', '_').toUpperCase(Locale.ROOT));
        }

        boolean ofNodes() {
            return this != POSTGRES_CRASHED && this != POSTGRES_FAILED_OVER;
        }

        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT).replace('_', ' ');
        }
    }

    private record Options(
        Duration duration, int nodes, long seed, Set<Kind> faults, @Nullable String otherVersion, @Nullable String pooler,
        LabPostgres.Standby standby, Path dir
    ) {
        static Options parse(String... args) throws IOException {
            Duration duration = Duration.ofMinutes(1);
            int nodes = 3;
            long seed = new Random().nextInt(1_000_000);
            Set<Kind> faults = EnumSet.allOf(Kind.class);
            String otherVersion = null;
            String pooler = null;
            LabPostgres.Standby standby = LabPostgres.Standby.NONE;
            Path dir = null;
            for (String arg : args) {
                String value = arg.substring(arg.indexOf('=') + 1);
                switch (arg.substring(0, arg.length() - value.length())) {
                    case "--duration=" -> duration = Duration.parse("PT" + value);
                    case "--nodes=" -> nodes = Integer.parseInt(value);
                    case "--seed=" -> seed = Long.parseLong(value);
                    case "--faults=" -> faults = EnumSet.copyOf(Arrays.stream(value.split(",")).map(Kind::of).toList());
                    case "--other-version=" -> otherVersion = value;
                    case "--pooler=" -> pooler = value;
                    case "--standby=" -> standby = LabPostgres.Standby.valueOf(value.toUpperCase(Locale.ROOT));
                    case "--dir=" -> dir = Files.createDirectories(Path.of(value)).toAbsolutePath();
                    default -> throw new IllegalArgumentException("Unknown option " + arg);
                }
            }
            if (standby == LabPostgres.Standby.NONE) {
                faults.remove(Kind.POSTGRES_FAILED_OVER);
            }
            return new Options(duration, nodes, seed, faults, otherVersion, pooler, standby, dir != null ? dir : Files.createTempDirectory("varde-lab"));
        }
    }

    /** What was broken, and from when to when. {@code happened}: whether the lab saw that it really broke. */
    private record Fault(Kind kind, String target, Instant from, Instant to, boolean happened) {}

    /**
     * How a run went. {@code faults} are those that really happened. {@code lost} counts pushes that were committed until an
     * asynchronous standby took over.
     */
    public record Result(Map<Kind, Long> faults, long tasks, long lost, List<String> problems, String report) {}

    @FunctionalInterface
    private interface Step {
        void run() throws Exception;
    }

    /** Returns whether it broke. */
    @FunctionalInterface
    private interface Break {
        boolean run() throws Exception;
    }

    private final Options options;
    private final Instant started = Instant.now();
    /** The pushes that are committed, as far as the producer was told, and since when. */
    private final Map<Long, Instant> acknowledged = new ConcurrentHashMap<>();
    private final List<Fault> faults = Collections.synchronizedList(new ArrayList<>());
    private final List<String> problems = Collections.synchronizedList(new ArrayList<>());
    private volatile boolean breaking = true;
    private volatile boolean pushing = true;

    private FailureLab(Options options) {
        this.options = options;
    }

    public static void main(String[] args) throws Exception {
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "off"); // The producer's; nodes have logs of their own
        Result result = run(args);
        System.out.println(result.report());
        System.exit(result.problems().isEmpty() ? 0 : 1);
    }

    public static Result run(String... args) throws Exception {
        return new FailureLab(Options.parse(args)).run();
    }

    private Result run() throws Exception {
        say("Seed " + options.seed() + ", " + options.nodes() + " nodes, " + options.duration() + ", files in " + options.dir());
        try (LabPostgres postgres = LabPostgres.start(options.dir(), options.standby());
             LabPooler pooler = options.pooler() == null ? null
                 : LabPooler.start(options.pooler(), options.dir(), postgres.port())) {
            prepare(postgres);
            List<Node> nodes = new ArrayList<>();
            try {
                for (int i = 0; i < options.nodes(); i++) {
                    Node node = new Node("node-" + i, new LabNetwork(pooler != null ? pooler.port() : postgres.port()),
                        pooler != null ? new LabNetwork(postgres.port()) : null, i % 2 == 1 ? options.otherVersion() : null);
                    nodes.add(node);
                    node.start(postgres);
                }
                List<Thread> threads = new ArrayList<>();
                Thread producer = thread("producer", () -> new Producer(postgres).run());
                Random seeds = new Random(options.seed());
                List<Kind> kinds = new ArrayList<>(options.faults().stream().filter(Kind::ofNodes).toList());
                Collections.shuffle(kinds, seeds);
                for (Node node : kinds.isEmpty() ? List.<Node>of() : nodes) {
                    Random random = new Random(seeds.nextLong());
                    List<Kind> own = new ArrayList<>(kinds);
                    threads.add(thread("faults of " + node.name, () -> breakNode(node, postgres, random, own)));
                    Collections.rotate(kinds, -1); // so that the nodes together soon had all
                }
                List<Kind> ofPostgres = new ArrayList<>(options.faults().stream().filter(kind -> !kind.ofNodes()).toList());
                if (!ofPostgres.isEmpty()) {
                    Random random = new Random(seeds.nextLong());
                    threads.add(thread("faults of postgres", () -> breakPostgres(postgres, random, ofPostgres)));
                }
                Thread.sleep(options.duration().toMillis());
                breaking = false;
                for (Thread thread : threads) {
                    thread.join();
                }
                Instant healed = Instant.now();
                say("Everything works again; every node must get something done");
                settle(postgres, nodes, healed);
                pushing = false;
                producer.join();
                say("No more work is coming; waiting until all is done");
                drain(postgres);
                check(postgres, nodes);
                Losses losses = checkBooks(postgres, nodes);
                if (pooler != null && !pooler.isUp()) {
                    problems.add("The pooler has stopped; see pgbouncer.log");
                }
                return new Result(faults.stream().filter(Fault::happened).collect(Collectors.groupingBy(Fault::kind, TreeMap::new,
                    Collectors.counting())), number(postgres, "SELECT count(*) FROM lab.effect"), losses.pushes(), List.copyOf(problems),
                    report(postgres, losses));
            } finally {
                for (Node node : nodes) {
                    node.end();
                }
            }
        }
    }

    private static void prepare(LabPostgres postgres) throws SQLException {
        try (HikariDataSource pool = LabNode.pool(postgres.url(postgres.port()), 2)) {
            SchemaMigrator.migrate(pool);
        }
        update(postgres, """
            CREATE SCHEMA lab;
            CREATE TABLE lab.round (round bigint PRIMARY KEY);
            CREATE TABLE lab.pushed (task_id bigint PRIMARY KEY, topic text, lane text, seq bigint, batch text);
            CREATE TABLE lab.flow (key text PRIMARY KEY, input text);
            CREATE TABLE lab.effect (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, topic text, task_id bigint, lane text,
                seq bigint, node text, started_at timestamptz, ended_at timestamptz DEFAULT clock_timestamp());
            CREATE INDEX ON lab.effect (topic, task_id);
            CREATE INDEX ON lab.effect (node, ended_at)""");
    }

    // -------------------------------------------------------------------------
    // Work
    // -------------------------------------------------------------------------

    /** Pushes with its own books in the same transaction, straight to Postgres. */
    private final class Producer {
        private final LabPostgres postgres;
        private final Random random = new Random();
        private final long[] seqs = new long[LANES];
        private long rounds;
        private int failures;

        Producer(LabPostgres postgres) {
            this.postgres = postgres;
        }

        void run() throws InterruptedException {
            VardeWorkflows workflows = VardeWorkflows.of(LabNode.flow("producer"));
            try (HikariDataSource pool = LabNode.pool(postgres.url(postgres.port()), 4);
                 HikariDataSource heartbeats = LabNode.pool(postgres.url(postgres.port()), 1);
                 Varde varde = LabNode.builder("producer", pool, heartbeats, workflows).processingEnabled(false).build()) {
                varde.start();
                while (pushing) {
                    long[] before = seqs.clone();
                    try (Connection conn = pool.getConnection()) {
                        conn.setAutoCommit(false);
                        push(conn, varde, workflows);
                        conn.commit();
                        acknowledged.put(rounds, Instant.now());
                    } catch (SQLException | RuntimeException e) {
                        if (postgres.isUp() && failures++ < 5) {
                            say("A push failed: " + e);
                        }
                        // It may have been committed all the same, so these numbers can't be used again
                        for (int lane = 0; lane < LANES; lane++) {
                            seqs[lane] = Math.max(seqs[lane], before[lane]) + 100;
                        }
                    }
                    rounds++;
                    Thread.sleep(25);
                }
            }
        }

        private void push(Connection conn, Varde varde, VardeWorkflows workflows) throws SQLException {
            try (Statement st = conn.createStatement()) {
                st.executeUpdate("INSERT INTO lab.round VALUES (" + rounds + ")");
            }
            List<TaskDraft<String>> drafts = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                int lane = random.nextInt(LANES);
                drafts.add(TaskDraft.ofInternal(LabNode.SINGLE, LabNode.TEXT, "lane-" + lane, Long.toString(++seqs[lane])));
            }
            book(conn, drafts, varde.on(conn).pushAll(drafts), null);
            for (TaskDraft<String> draft : List.of(
                    TaskDraft.ofInternal(LabNode.FAIR, LabNode.TEXT, "tenant-" + random.nextInt(TENANTS), "0"),
                    TaskDraft.ofInternal(LabNode.PLAIN, LabNode.TEXT, "plain", "0"))) {
                book(conn, List.of(draft), List.of(varde.on(conn).push(draft)), null);
            }
            if (rounds % 20 == 0) {
                String name = "batch-" + Instant.now().toEpochMilli() + "-" + rounds;
                List<TaskDraft<String>> members = Collections.nCopies(5, TaskDraft.ofInternal(LabNode.PLAIN, LabNode.TEXT, name, "0"));
                book(conn, members, varde.on(conn).batches().pushAll(name, members,
                    TaskDraft.ofInternal(LabNode.DONE, LabNode.TEXT, name, "0")).results(), name);
            }
            if (rounds % 5 == 0) {
                String key = Long.toString(Instant.now().toEpochMilli() * 1_000 + rounds % 1_000);
                // None of these in the end, or everything would wait for them
                boolean mayPause = seconds(Instant.now()) + LabNode.LONG_PAUSE.toSeconds() < options.duration().toSeconds();
                String input = mayPause && rounds % 25 == 0 ? LabNode.LONG : "short";
                workflows.on(conn).start(LabNode.Flow.class, key, input);
                try (Statement st = conn.createStatement()) {
                    st.executeUpdate("INSERT INTO lab.flow VALUES ('" + key + "', '" + input + "')");
                }
            }
        }

        private static void book(
            Connection conn, List<TaskDraft<String>> drafts, List<PushResult> pushed, @Nullable String batch
        ) throws SQLException {
            try (var insert = conn.prepareStatement("INSERT INTO lab.pushed VALUES (?, ?, ?, ?, ?)")) {
                for (int i = 0; i < drafts.size(); i++) {
                    TaskDraft<String> draft = drafts.get(i);
                    insert.setLong(1, pushed.get(i).taskId());
                    insert.setString(2, draft.topicName());
                    insert.setString(3, draft.identifier());
                    insert.setLong(4, Long.parseLong(String.valueOf(draft.payload())));
                    insert.setString(5, batch);
                    insert.addBatch();
                }
                insert.executeBatch();
            }
        }
    }

    // -------------------------------------------------------------------------
    // Faults
    // -------------------------------------------------------------------------

    /** A node in a process of its own, behind a network of its own. */
    private final class Node {
        private final String name;
        private final LabNetwork network;
        /** What it listens through, if that is not the same. */
        private final @Nullable LabNetwork listenNetwork;
        private final @Nullable String otherVersion;
        private @Nullable Process process;
        private long clockAheadMs;

        Node(String name, LabNetwork network, @Nullable LabNetwork listenNetwork, @Nullable String otherVersion) {
            this.name = name;
            this.network = network;
            this.listenNetwork = listenNetwork;
            this.otherVersion = otherVersion;
        }

        void start(LabPostgres postgres) throws IOException {
            String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            String classes = System.getProperty("java.class.path");
            // A pooler in transaction mode passes on no notifications, so with one the nodes listen at Postgres itself
            List<String> command = new ArrayList<>(List.of(java, "-Xmx256m", "-XX:+UseSerialGC", "-Xshare:off",
                "-Dorg.slf4j.simpleLogger.showDateTime=true", "-Dorg.slf4j.simpleLogger.dateTimeFormat=HH:mm:ss.SSS"));
            command.addAll(List.of(LabClock.arguments(options.dir(), clockAheadMs)));
            command.addAll(List.of("-cp", otherVersion != null ? otherVersion + File.pathSeparator + classes : classes,
                LabNode.class.getName(), name, postgres.url(network.port()),
                listenNetwork != null ? postgres.url(listenNetwork.port()) : "", book().toString()));
            process = new ProcessBuilder(command)
                .redirectError(ProcessBuilder.Redirect.appendTo(options.dir().resolve(name + ".log").toFile())).start();
        }

        /** Where it writes what it finished. */
        Path book() {
            return options.dir().resolve(name + "-finished.txt");
        }

        /** Tells the node to break something of its own. Returns what it says to that, or null if it has died. */
        @Nullable Long tell(String order) throws IOException {
            BufferedWriter orders = process().outputWriter();
            orders.write(order);
            orders.newLine();
            orders.flush();
            String answer = process().inputReader().readLine();
            return answer == null ? null : Long.valueOf(answer);
        }

        /** Writes down what its threads do, the virtual ones too. */
        void dumpThreads() throws InterruptedException {
            try {
                Process jcmd = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "jcmd").toString(),
                    Long.toString(process().pid()), "Thread.dump_to_file", "-overwrite", options.dir().resolve(name + "-threads.txt").toString())
                    .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
                if (!jcmd.waitFor(20, TimeUnit.SECONDS)) {
                    jcmd.destroyForcibly();
                }
            } catch (IOException e) {
                say("Could not see what the threads of " + name + " do: " + e);
            }
        }

        void setClock(long aheadMs) throws IOException {
            clockAheadMs = aheadMs;
            Long off = tell(LabNode.CLOCK + aheadMs);
            if (off == null || Math.abs(off - aheadMs) > 1_000) {
                throw new IllegalStateException("The clock of " + name + " is " + off + " ms ahead, not " + aheadMs);
            }
        }

        List<LabNetwork> networks() {
            return listenNetwork == null ? List.of(network) : List.of(network, listenNetwork);
        }

        LabNetwork listenNetwork() {
            return listenNetwork == null ? network : listenNetwork;
        }

        void heal() {
            networks().forEach(LabNetwork::heal);
        }

        Process process() {
            Process running = process;
            if (running == null) {
                throw new IllegalStateException(name + " does not run");
            }
            return running;
        }

        void end() throws IOException {
            if (process != null) {
                process.destroyForcibly();
            }
            for (LabNetwork own : networks()) {
                own.close();
            }
        }
    }

    /** @param kinds goes through these in their order, then in another one, and so on */
    private void breakNode(Node node, LabPostgres postgres, Random random, List<Kind> kinds) throws Exception {
        for (int i = 0; rest(random, 2_000, 6_000); i++) {
            if (i == kinds.size()) {
                Collections.shuffle(kinds, random);
                i = 0;
            }
            Kind kind = kinds.get(i);
            // Often shorter than the lease, and often longer
            long ms = random.nextInt(200, (int) LabNode.LEASE.toMillis() * 5 / 2);
            switch (kind) {
                case KILLED -> during(kind, node.name, ms, did(() -> node.process().destroyForcibly().waitFor()), () -> node.start(postgres));
                case STOPPED -> during(kind, node.name, 0, did(() -> {
                    node.process().destroy();
                    if (!node.process().waitFor(30, TimeUnit.SECONDS)) {
                        problems.add(node.name + " did not stop within 30 seconds");
                        node.process().destroyForcibly().waitFor();
                    }
                }), () -> node.start(postgres));
                case FROZEN -> during(kind, node.name, ms, did(() -> Signals.send("STOP", node.process().pid())),
                    () -> Signals.send("CONT", node.process().pid()));
                case NETWORK_SILENT -> during(kind, node.name, ms, did(() -> node.networks().forEach(n -> n.silent(true))), node::heal);
                case NETWORK_SLOW -> {
                    int delay = random.nextInt(20, 400);
                    during(kind, node.name, ms, did(() -> node.networks().forEach(n -> n.delay(delay))), node::heal);
                }
                case ANSWERS_LOST -> during(kind, node.name, ms, did(() -> node.networks().forEach(n -> n.loseAnswers(0.05))), node::heal);
                case NETWORK_CUT -> during(kind, node.name, 0, did(() -> node.networks().forEach(LabNetwork::cut)), () -> { });
                case LISTEN_SILENT -> during(kind, node.name, ms, node.listenNetwork()::silenceListening, node::heal);
                case LISTEN_CUT -> during(kind, node.name, 0, node.listenNetwork()::cutListening, () -> { });
                case POOL_TAKEN -> during(kind, node.name, ms, () -> Long.valueOf(LabNode.POOL).equals(node.tell(LabNode.TAKE)),
                    () -> node.tell(LabNode.GIVE_BACK));
                case CLOCK_SET -> {
                    // From half a second to two hours, ahead or behind. It stays like that, as nothing else sets it right
                    long ahead = Math.round(Math.pow(10, random.nextDouble(2.7, 6.86))) * (random.nextBoolean() ? 1 : -1);
                    during(kind, node.name, 0, did(() -> node.setClock(ahead)), () -> { });
                    say(node.name + ": its clock is " + ahead / 1e3 + " s ahead now");
                }
                case POSTGRES_CRASHED, POSTGRES_FAILED_OVER -> throw new IllegalArgumentException(kind + " does not happen to a node");
            }
        }
    }

    private static Break did(Step step) {
        return () -> {
            step.run();
            return true;
        };
    }

    private void breakPostgres(LabPostgres postgres, Random random, List<Kind> kinds) throws Exception {
        for (int i = 0; rest(random, i == 0 ? 2_000 : 8_000, i == 0 ? 6_000 : 20_000); i++) {
            if (i % kinds.size() == 0) {
                Collections.shuffle(kinds, random);
            }
            Kind kind = kinds.get(i % kinds.size());
            if (kind == Kind.POSTGRES_CRASHED) {
                during(kind, "all", random.nextInt(0, (int) LabNode.LEASE.toMillis() * 2), did(postgres::crash), postgres::startAgain);
            } else {
                long quietMs = random.nextInt(200, 1_000);
                long readOnlyMs = random.nextInt(0, (int) LabNode.LEASE.toMillis() * 2);
                during(kind, "all", 0, did(() -> postgres.failOver(quietMs, readOnlyMs)), () -> { });
                postgres.addStandby();
            }
        }
    }

    /** Waits for the next fault. False when there is none to come. */
    private boolean rest(Random random, int least, int most) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(random.nextInt(least, most));
        while (breaking && System.nanoTime() < end) {
            Thread.sleep(50);
        }
        return breaking;
    }

    private void during(Kind kind, String target, long ms, Break breaks, Step heals) throws Exception {
        Instant from = Instant.now();
        boolean happened = breaks.run();
        Thread.sleep(ms);
        heals.run();
        Fault fault = new Fault(kind, target, from, Instant.now(), happened);
        faults.add(fault);
        say(target + ": " + kind + " for " + Duration.between(from, fault.to()).toMillis() + " ms"
            + (happened ? "" : ", but it had no effect"));
    }

    private Thread thread(String name, Step work) {
        return Thread.ofPlatform().name(name).daemon().start(() -> {
            try {
                work.run();
            } catch (Exception e) {
                problems.add("The lab itself failed in " + name + ": " + e);
                e.printStackTrace();
            }
        });
    }

    private void say(String message) {
        System.out.printf(Locale.ROOT, "%6.1f s  %s%n", seconds(Instant.now()), message);
    }

    private double seconds(Instant time) {
        return Duration.between(started, time).toMillis() / 1e3;
    }

    // -------------------------------------------------------------------------
    // Checks
    // -------------------------------------------------------------------------

    /** A batch may complete half a minute after its last member, if the node that was to complete it has failed. */
    private static final String OPEN = """
        SELECT (SELECT count(*) FROM varde.run_queue) + (SELECT count(*) FROM varde.workflow_run WHERE status NOT IN (3, 4, 5, 6))
            + (SELECT count(*) FROM varde.task_batch WHERE state <> 2)""";

    private void settle(LabPostgres postgres, List<Node> nodes, Instant healed) throws SQLException, InterruptedException {
        long end = System.nanoTime() + SETTLE.toNanos();
        for (Node node : nodes) {
            while (number(postgres, "SELECT count(*) FROM lab.effect WHERE node = '%s' AND ended_at > '%s'".formatted(node.name, healed)) == 0) {
                if (System.nanoTime() > end) {
                    node.dumpThreads();
                    problems.add(node.name + " did nothing for " + SETTLE + " after the last fault; see its log and its threads");
                    break;
                }
                Thread.sleep(100);
            }
        }
        // After an async failover, a node whose last renewal was lost may still run a task before its next heartbeat rejoins
        while (number(postgres, "SELECT count(*) FROM varde.node WHERE stopped_at IS NULL AND expires_at > now()") != nodes.size()) {
            if (System.nanoTime() > end) {
                break;
            }
            Thread.sleep(100);
        }
    }

    private void drain(LabPostgres postgres) throws SQLException, InterruptedException {
        long end = System.nanoTime() + DRAIN.toNanos();
        while (number(postgres, OPEN) > 0) {
            if (System.nanoTime() > end) {
                problems.add(number(postgres, OPEN) + " tasks, batches and workflow runs are not done " + DRAIN + " after the last fault");
                return;
            }
            Thread.sleep(200);
        }
    }

    private void check(LabPostgres postgres, List<Node> nodes) throws SQLException, InterruptedException {
        none(postgres, "tasks were lost", """
            SELECT p.task_id FROM lab.pushed p WHERE NOT EXISTS
                (SELECT 1 FROM lab.effect e WHERE e.topic = p.topic AND e.task_id = p.task_id)""");
        none(postgres, "tasks took effect more than once", """
            SELECT topic, task_id FROM lab.effect WHERE topic NOT LIKE 'flow%' GROUP BY topic, task_id HAVING count(*) > 1""");
        none(postgres, "tasks took effect that were never pushed", """
            SELECT e.task_id FROM lab.effect e WHERE e.topic IN ('lab-single', 'lab-fair', 'lab-plain')
                AND NOT EXISTS (SELECT 1 FROM lab.pushed p WHERE p.task_id = e.task_id)""");
        none(postgres, "tasks did not push their follow-up exactly once", """
            SELECT p.task_id FROM lab.effect p LEFT JOIN lab.effect f ON f.topic = 'lab-follow' AND f.seq = p.task_id
            WHERE p.topic = 'lab-plain' GROUP BY p.task_id HAVING count(f.id) <> 1""");
        none(postgres, "SINGULAR tasks ran before one that was pushed earlier", """
            SELECT id FROM (SELECT id, seq, lag(seq) OVER (PARTITION BY lane ORDER BY id) AS before
                FROM lab.effect WHERE topic = 'lab-single') e WHERE before >= seq""");
        none(postgres, "SINGULAR tasks of one key ran at once", """
            SELECT id FROM (SELECT id, started_at, lag(ended_at) OVER (PARTITION BY lane ORDER BY id) AS before
                FROM lab.effect WHERE topic = 'lab-single') e WHERE before > started_at""");
        none(postgres, "FAIR tasks ran beside as many of their key as may run", """
            SELECT e.id FROM lab.effect e JOIN lab.effect o ON o.topic = e.topic AND o.lane = e.lane
                AND o.started_at <= e.started_at AND o.ended_at > e.started_at
            WHERE e.topic = 'lab-fair' GROUP BY e.id HAVING count(*) > %d""".formatted(LabNode.FAIR_LIMIT));
        none(postgres, "batches did not complete once, after all their members", """
            SELECT b.batch FROM (SELECT p.batch, max(e.ended_at) AS members FROM lab.pushed p JOIN lab.effect e ON e.task_id = p.task_id
                AND e.topic = p.topic WHERE p.batch IS NOT NULL GROUP BY p.batch) b
            LEFT JOIN lab.effect d ON d.topic = 'lab-done' AND d.lane = b.batch
            GROUP BY b.batch, b.members HAVING count(d.id) <> 1 OR min(d.started_at) < b.members""");
        none(postgres, "workflow runs did not do both steps once, in order", """
            SELECT w.key FROM lab.flow w LEFT JOIN lab.effect f ON f.topic = 'flow-first' AND f.lane = w.key
                LEFT JOIN lab.effect s ON s.topic = 'flow-second' AND s.lane = w.key
            GROUP BY w.key HAVING count(f.id) <> 1 OR count(s.id) <> 1 OR min(s.id) < min(f.id)""");
        none(postgres, "workflow runs hardly slept, although they should have for " + LabNode.LONG_PAUSE, """
            SELECT w.key, s.started_at - f.ended_at AS slept FROM lab.flow w
                JOIN lab.effect f ON f.topic = 'flow-first' AND f.lane = w.key
                JOIN lab.effect s ON s.topic = 'flow-second' AND s.lane = w.key
            WHERE w.input = '%s' AND s.started_at - f.ended_at < interval '1 second'""".formatted(LabNode.LONG));
        none(postgres, "workflow runs did not succeed", "SELECT business_key, status FROM varde.workflow_run WHERE status <> 3");
        none(postgres, "tasks became dead letters", "SELECT task_id FROM varde.task_outcome WHERE outcome = 6");
        long leases = waitForLeases(postgres, nodes.size(), Duration.ofSeconds(5));
        if (leases != nodes.size()) {
            problems.add(leases + " nodes have a lease, not " + nodes.size());
        }
        for (Node node : nodes) {
            if (!node.process().isAlive()) {
                problems.add(node.name + " has died; see its log");
            }
        }
    }

    private static long waitForLeases(LabPostgres postgres, int expected, Duration timeout)
            throws SQLException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            long leases = number(postgres, "SELECT count(*) FROM varde.node WHERE stopped_at IS NULL AND expires_at > now()");
            if (leases == expected || System.nanoTime() > deadline) {
                return leases;
            }
            Thread.sleep(100);
        }
    }

    /** What was committed and is gone, because an asynchronous standby took over without it. */
    private record Losses(int pushes, int finished) {}

    /** Compares the database with what the lab and the nodes wrote down when they were told that it was committed. */
    private Losses checkBooks(LabPostgres postgres, List<Node> nodes) throws SQLException, IOException {
        Set<Long> kept = new HashSet<>();
        try (Connection conn = postgres.connect(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT round FROM lab.round")) {
            while (rs.next()) {
                kept.add(rs.getLong(1));
            }
        }
        List<Instant> pushes = acknowledged.entrySet().stream().filter(push -> !kept.contains(push.getKey())).map(Map.Entry::getValue).toList();
        // A task that is finished twice was not finished any more after the first time
        Map<String, List<Instant>> finished = new HashMap<>();
        for (Node node : nodes) {
            for (String line : Files.exists(node.book()) ? Files.readAllLines(node.book()) : List.<String>of()) {
                int tab = line.indexOf('\t');
                finished.computeIfAbsent(line.substring(0, tab), _ -> new ArrayList<>()).add(Instant.parse(line.substring(tab + 1)));
            }
        }
        List<Instant> undone = finished.values().stream().flatMap(times -> times.stream().sorted().limit(times.size() - 1)).toList();
        explain(postgres, "pushes were committed and are gone", pushes);
        explain(postgres, "tasks were finished and ran again", undone);
        return new Losses(pushes.size(), undone.size());
    }

    /** What was committed may only be gone if the standby that took over next was asynchronous and had lost touch by then. */
    private void explain(LabPostgres postgres, String problem, List<Instant> gone) {
        List<Instant> unexplained = gone.stream().filter(time -> options.standby() != LabPostgres.Standby.ASYNC
            || postgres.failovers().stream().noneMatch(f -> time.isAfter(f.quietFrom().minusMillis(200)) && time.isBefore(f.crashed().plusMillis(200)))).toList();
        if (!unexplained.isEmpty()) {
            problems.add(unexplained.size() + " " + problem + ", such as one of " + seconds(unexplained.getFirst()) + " s");
        }
    }

    private void none(LabPostgres postgres, String problem, String sql) throws SQLException {
        long count = number(postgres, "SELECT count(*) FROM (" + sql + ") bad");
        if (count > 0) {
            problems.add(count + " " + problem + ", such as " + text(postgres, "SELECT bad::text FROM (" + sql + ") bad LIMIT 1"));
        }
    }

    /** How long it took from the end of each kind of fault until the node, or any for one of Postgres, got something done. */
    private String report(LabPostgres postgres, Losses losses) throws SQLException {
        Map<Kind, List<Long>> recoveries = new TreeMap<>();
        List<Fault> all = faults.stream().filter(Fault::happened).toList();
        StringBuilder slow = new StringBuilder();
        for (Fault fault : all) {
            List<Long> times = recoveries.computeIfAbsent(fault.kind(), _ -> new ArrayList<>());
            String at = text(postgres, "SELECT extract(epoch FROM min(ended_at) - '%s') * 1000 FROM lab.effect WHERE ended_at > '%s'"
                .formatted(fault.to(), fault.to()) + (fault.target().equals("all") ? "" : " AND node = '" + fault.target() + "'"));
            long ms = at == null ? -1 : (long) Double.parseDouble(at);
            boolean delayed = all.stream().anyMatch(other -> !other.equals(fault) && delays(other, fault, ms));
            times.add(delayed ? -1 : ms);
            if (!delayed && ms > 1_000) {
                slow.append(String.format(Locale.ROOT, "- %s, %s until %.1f s: %d ms%n", fault.target(), fault.kind(), seconds(fault.to()), ms));
            }
        }
        StringBuilder out = new StringBuilder(String.format(Locale.ROOT, "%nSeed %d: %d faults, %d tasks and %d workflow runs%n%n%-20s %6s %12s %12s%n",
            options.seed(), all.size(), number(postgres, "SELECT count(*) FROM lab.effect WHERE topic NOT LIKE 'flow%'"),
            number(postgres, "SELECT count(*) FROM lab.flow"), "fault", "times", "median (ms)", "longest (ms)"));
        recoveries.forEach((kind, times) -> {
            List<Long> sorted = times.stream().filter(ms -> ms >= 0).sorted().toList();
            out.append(String.format(Locale.ROOT, "%-20s %6d %12s %12s%n", kind, times.size(),
                sorted.isEmpty() ? "-" : sorted.get(sorted.size() / 2), sorted.isEmpty() ? "-" : sorted.getLast()));
        });
        out.append("The times are from the end of a fault until the node got something done, without those that another fault delayed.\n\n");
        if (options.standby() == LabPostgres.Standby.ASYNC) {
            out.append(String.format(Locale.ROOT, "The standby took over without %d of %d pushes that were committed, and %d finished tasks"
                + " ran again.%nThat is right for those of the last second before a crash. Any others are among the problems.%n%n",
                losses.pushes(), acknowledged.size(), losses.finished()));
        }
        if (!slow.isEmpty()) {
            out.append("Slow:\n").append(slow).append('\n');
        }
        out.append(problems.isEmpty() ? "No problems found" : problems.size() + " PROBLEMS");
        problems.forEach(problem -> out.append("\n- ").append(problem));
        return out.toString();
    }

    /** Whether the other fault was there too in the {@code ms} that it took to recover from this one. */
    private static boolean delays(Fault other, Fault fault, long ms) {
        return (other.target().equals(fault.target()) || other.target().equals("all"))
            && other.from().isBefore(fault.to().plusMillis(ms)) && other.to().isAfter(fault.to());
    }

    private static void update(LabPostgres postgres, String sql) throws SQLException {
        try (Connection conn = postgres.connect(); Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private static long number(LabPostgres postgres, String sql) throws SQLException {
        String value = text(postgres, sql);
        return value == null ? 0 : Long.parseLong(value);
    }

    private static @Nullable String text(LabPostgres postgres, String sql) throws SQLException {
        try (Connection conn = postgres.connect(); Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }
}
