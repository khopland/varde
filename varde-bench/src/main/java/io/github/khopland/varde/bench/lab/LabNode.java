package io.github.khopland.varde.bench.lab;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowSpec;

/**
 * A node in a process of its own. Its handlers take a while, fail now and then, and write what they did to {@code lab.effect}
 * in the transaction that completes the task.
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

    /** Two transactional steps with a pause between them. */
    interface Flow extends WorkflowSpec<String, String> {}

    private LabNode() {}

    /** Runs a node with this name on this database, listening at that one, if any, until the process is told to stop. */
    public static void main(String[] args) throws InterruptedException {
        String name = args[0];
        VardeWorkflows workflows = VardeWorkflows.of(flow(name));
        Varde.Builder builder = builder(name, pool(args[1], 8), pool(args[1], 2), workflows);
        if (!args[2].isEmpty()) {
            builder.listenUrl(args[2]);
        }
        Varde varde = builder.build();
        Runtime.getRuntime().addShutdownHook(new Thread(varde::close));
        while (!varde.isRunning()) {
            try {
                varde.start();
            } catch (RuntimeException e) {
                System.out.println("Could not start, as Postgres may be gone just now: " + e);
                Thread.sleep(200);
            }
        }
        Thread.currentThread().join(); // Varde's own threads are virtual, which don't keep a process alive
    }

    static HikariDataSource pool(String url, int size) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setMaximumPoolSize(size);
        config.setConnectionTimeout(2_000);
        config.setValidationTimeout(1_000);
        config.setInitializationFailTimeout(-1);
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
        Instant start = Instant.now();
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
                .sleep("pause", Duration.ofMillis(100))
                .transactBatchVoid("second", (conn, runs, _) -> steps(conn, "flow-second", runs, node))
                .returns(String.class)
        };
    }

    private static void steps(Connection conn, String step, List<? extends Workflow.Run<String>> runs, String node) throws SQLException {
        for (Workflow.Run<String> run : runs) {
            long number = Long.parseLong(run.businessKey());
            effect(conn, step, number, run.businessKey(), number, node, Instant.now());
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
