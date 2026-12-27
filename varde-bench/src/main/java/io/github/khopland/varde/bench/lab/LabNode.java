package io.github.khopland.varde.bench.lab;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;
import java.util.concurrent.ThreadLocalRandom;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowSpec;

/**
 * A node in a process of its own. Its handlers take a while, fail now and then, and write what they did to {@code lab.effect}
 * in the transaction that completes the task. It breaks itself when it is told to on its standard input, and says on its
 * standard output what came of it.
 */
public final class LabNode {

    static final String SINGLE = "lab-single";
    static final String FAIR = "lab-fair";
    static final String PLAIN = "lab-plain";
    static final String FOLLOW = "lab-follow";
    static final String DONE = "lab-done";
    static final int FAIR_LIMIT = 2;
    static final TypeRef<String> TEXT = TypeRef.of(String.class);
    static final Duration LEASE = Duration.ofSeconds(3);
    static final int POOL = 8;
    /** Takes every connection of the pool, and says how many it got. */
    static final String TAKE = "take";
    static final String GIVE_BACK = "give back";
    /** Sets the clock so many milliseconds ahead, and says how far off it is. */
    static final String CLOCK = "clock ";

    /**
     * What a run sleeps whose input is {@link #LONG}. A node may misjudge the time of the database by as long as an answer takes,
     * at most the 10 seconds that the driver waits for one, so this is longer.
     */
    static final Duration LONG_PAUSE = Duration.ofSeconds(12);
    static final String LONG = "long";

    /** Two transactional steps with a pause between them. */
    interface Flow extends WorkflowSpec<String, String> {}

    private LabNode() {}

    /**
     * Runs a node with this name on this database, listening at that one, if any, until the process is told to stop. It writes
     * down each task that it was told is finished, since the database may forget.
     */
    public static void main(String[] args) throws InterruptedException, IOException {
        String name = args[0];
        VardeWorkflows workflows = VardeWorkflows.of(flow(name));
        HikariDataSource pool = pool(args[1], POOL);
        Thread.ofPlatform().name("lab-orders").daemon().start(() -> obey(pool));
        Varde.Builder builder = builder(name, pool, pool(args[1], 2), workflows);
        if (!args[2].isEmpty()) {
            builder.listenUrl(args[2]);
        }
        PrintStream book = new PrintStream(new FileOutputStream(args[3], true), true, StandardCharsets.UTF_8);
        builder.observer(new VardeObserver() {
            @Override
            public void onEvent(TaskEvent event) {
                if (event instanceof TaskEvent.Completed done) {
                    TaskEvent.Run run = done.run();
                    book.println(run.topic() + " " + run.taskId() + " " + run.createdAt() + "\t" + LabClock.trueTime());
                }
            }
        });
        Varde varde = builder.build();
        Runtime.getRuntime().addShutdownHook(new Thread(varde::close));
        while (!varde.isRunning()) {
            try {
                varde.start();
            } catch (RuntimeException e) {
                System.err.println("Could not start, as Postgres may be gone just now: " + e);
                Thread.sleep(200);
            }
        }
        Thread.currentThread().join(); // Varde's own threads are virtual, which don't keep a process alive
    }

    private static void obey(HikariDataSource pool) {
        List<Connection> taken = new ArrayList<>();
        Scanner orders = new Scanner(System.in, StandardCharsets.UTF_8);
        while (orders.hasNextLine()) {
            String order = orders.nextLine();
            if (order.equals(TAKE)) {
                System.out.println(take(pool, taken));
            } else if (order.equals(GIVE_BACK)) {
                taken.forEach(LabNode::giveBack);
                taken.clear();
                System.out.println(0);
            } else if (order.startsWith(CLOCK)) {
                System.setProperty(LabClock.AHEAD, order.substring(CLOCK.length()));
                System.out.println(Instant.now().toEpochMilli() - System.currentTimeMillis());
            }
        }
    }

    private static int take(HikariDataSource pool, List<Connection> taken) {
        long end = System.nanoTime() + Duration.ofSeconds(4).toNanos();
        while (taken.size() < POOL && System.nanoTime() < end) {
            try {
                taken.add(pool.getConnection());
            } catch (SQLException e) {
                // Postgres is gone, or the handlers had them all
            }
        }
        return taken.size();
    }

    private static void giveBack(Connection connection) {
        try {
            connection.close();
        } catch (SQLException e) {
            // Postgres has ended it already
        }
    }

    static HikariDataSource pool(String url, int size) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setMaximumPoolSize(size);
        config.setConnectionTimeout(2_000);
        config.setValidationTimeout(1_000);
        config.setInitializationFailTimeout(-1);
        // HikariCP asks the first connection for its isolation level. If Postgres goes away just then, it takes the level to
        // be -1, and every later connection fails on that until the process restarts.
        config.setTransactionIsolation("TRANSACTION_READ_COMMITTED");
        config.addDataSourceProperty("socketTimeout", 10);
        config.addDataSourceProperty("connectTimeout", 2);
        return new HikariDataSource(config);
    }

    static Varde.Builder builder(String name, HikariDataSource pool, HikariDataSource heartbeats, VardeWorkflows workflows) {
        Varde.Builder builder = Varde.builder(pool).heartbeatDataSource(heartbeats).nodeName(name).migrateSchema(false)
            .nodeLease(LEASE).heartbeatInterval(Duration.ofMillis(500)).shutdownDrainTimeout(Duration.ofSeconds(2))
            .internalTopic(topic(SINGLE, options(8).ordering(Ordering.SINGULAR), name))
            .internalTopic(topic(FAIR, options(8).ordering(Ordering.FAIR).maxConcurrencyPerKey(FAIR_LIMIT), name))
            .internalTopic(topic(PLAIN, options(16), name))
            .internalTopic(topic(FOLLOW, options(8), name))
            .internalTopic(topic(DONE, options(4), name));
        builder.configure(workflows);
        return builder;
    }

    private static TopicOptions.Builder options(int concurrency) {
        return TopicOptions.builder().concurrency(concurrency).batchSize(Math.min(4, concurrency))
            .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(20), Duration.ofMillis(200)).forever());
    }

    private static InternalTopic<String> topic(String topic, TopicOptions.Builder options, String node) {
        return InternalTopic.of(topic, TEXT, options.build(), task -> handle(topic, task, node));
    }

    private static Decision handle(String topic, Task<String> task, String node) throws InterruptedException {
        Instant start = LabClock.trueTime();
        work();
        task.onCommit(conn -> effect(conn, topic, task.id(), task.identifier(), Long.parseLong(String.valueOf(task.payload())), node, start));
        if (topic.equals(PLAIN)) {
            task.push(TaskDraft.ofInternal(FOLLOW, TEXT, task.identifier(), Long.toString(task.id())));
        }
        return Decision.success();
    }

    /** Mostly a few milliseconds, at times longer than a lease, and at times a failure. */
    private static void work() throws InterruptedException {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        Thread.sleep(random.nextInt(500) == 0 ? LEASE.toMillis() + 500 : random.nextInt(20));
        switch (random.nextInt(100)) {
            case 0, 1, 2 -> throw new IllegalStateException("simulated");
            case 3 -> throw new NoClassDefFoundError("simulated");
            default -> { }
        }
    }

    static WorkflowHandler<?, ?>[] flow(String node) {
        return new WorkflowHandler<?, ?>[] {
            Workflow.forSpec(Flow.class)
                .transactBatchVoid("first", (conn, runs, _) -> steps(conn, "flow-first", runs, node))
                .step("work", String.class, (_, _) -> {
                    work();
                    return "worked";
                })
                .sleep("pause", (run, _) -> LONG.equals(run.input()) ? LONG_PAUSE : Duration.ofMillis(100))
                .transactBatchVoid("second", (conn, runs, _) -> steps(conn, "flow-second", runs, node))
                .returns(String.class)
        };
    }

    private static void steps(Connection conn, String step, List<? extends Workflow.Run<String>> runs, String node) throws SQLException {
        for (Workflow.Run<String> run : runs) {
            long number = Long.parseLong(run.businessKey());
            effect(conn, step, number, run.businessKey(), number, node, LabClock.trueTime());
        }
    }

    private static void effect(
        Connection conn, String topic, long task, String lane, long seq, String node, Instant start
    ) throws SQLException {
        try (PreparedStatement insert = conn.prepareStatement(
                "INSERT INTO lab.effect (topic, task_id, lane, seq, node, started_at) VALUES (?, ?, ?, ?, ?, ?::timestamptz)")) {
            insert.setString(1, topic);
            insert.setLong(2, task);
            insert.setString(3, lane);
            insert.setLong(4, seq);
            insert.setString(5, node);
            insert.setString(6, start.toString());
            insert.executeUpdate();
        }
    }
}
