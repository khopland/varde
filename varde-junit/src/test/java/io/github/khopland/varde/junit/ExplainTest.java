package io.github.khopland.varde.junit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TaskExplanation.Cause;
import io.github.khopland.varde.TaskExplanation.Reason;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/** {@code VardeAdmin.explain}: a reason for everything that can keep a task waiting. */
class ExplainTest {

    @VardeName("ex-fifo")
    interface Fifo extends TopicHandler<String> {}

    @VardeName("ex-singular")
    interface Singular extends TopicHandler<String> {}

    @VardeName("ex-fair")
    interface Fair extends TopicHandler<String> {}

    @VardeName("ex-elsewhere")
    interface Elsewhere extends TopicHandler<String> {}

    private final CountDownLatch release = new CountDownLatch(1);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(this::handlers);

    private void handlers(Varde.Builder builder) {
        builder.handler(new Fifo() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).succeededRetentionDays(7);
            }

            @Override
            public Decision handle(Task<String> task) throws Exception {
                return ExplainTest.this.handle(task);
            }
        }).handler(new Singular() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.succeededRetentionDays(7).ordering(Ordering.SINGULAR).laneBlocking(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED)
                    .retryPolicy(RetryPolicy.exponential(Duration.ofMinutes(5), Duration.ofMinutes(5)).attempts(2));
            }

            @Override
            public Decision handle(Task<String> task) throws Exception {
                return ExplainTest.this.handle(task);
            }
        }).handler(new Fair() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.succeededRetentionDays(7).ordering(Ordering.FAIR).maxConcurrencyPerKey(1);
            }

            @Override
            public Decision handle(Task<String> task) throws Exception {
                return ExplainTest.this.handle(task);
            }
        });
    }

    private Decision handle(Task<String> task) throws InterruptedException {
        return switch (String.valueOf(task.payload())) {
            case "wait" -> {
                release.await();
                yield Decision.success();
            }
            case "fail" -> Decision.retry(new IllegalStateException("no luck"));
            case "die" -> Decision.deadLetter(new IllegalStateException("broken for good"));
            case "aside" -> Decision.suspend("ask Kari");
            default -> Decision.success();
        };
    }

    @AfterEach
    void letGo() {
        release.countDown();
    }

    private VardeAdmin admin() {
        return ext.varde().admin();
    }

    private TaskExplanation explain(long task) {
        return admin().explain(task).orElseThrow();
    }

    @Test
    void namesWhatHoldsBackATaskOfAnyTopic() {
        long first = ext.varde().push(Fifo.class, "a", "ok").taskId();
        assertThat(explain(first).topic()).isEqualTo("ex-fifo");
        assertThat(explain(first).reasons()).containsExactly(
            new Reason(Cause.NOTHING, "Nothing holds it back, so a node is about to take it", null, null));

        long second = ext.varde().push(Fifo.class, "b", "ok").taskId();
        assertThat(explain(second).reasons()).containsExactly(
            new Reason(Cause.QUEUE, "There is 1 task of the topic ahead of it", first, null));

        admin().topic(Fifo.class).pause("the ERP is down", "kari");
        assertThat(explain(second).reasons()).extracting(Reason::cause).containsExactly(Cause.TOPIC_PAUSED, Cause.QUEUE);
        assertThat(explain(second).reasons().getFirst().message()).isEqualTo("The topic is paused by kari: the ERP is down");
        admin().topic(Fifo.class).resume();

        admin().tasks(second).suspend("later");
        assertThat(explain(second).reasons()).extracting(Reason::message).containsExactly("It is suspended: later");

        long delayed = ext.varde().push(TaskDraft.builder(Fifo.class, "c").payload("ok").delay(Duration.ofHours(1)).build()).taskId();
        Reason due = explain(delayed).reasons().getFirst();
        assertThat(due.cause()).isEqualTo(Cause.SCHEDULED);
        assertThat(due.at()).isAfter(Instant.now().plusSeconds(3_000));

        ext.tester().drain(Fifo.class);
        assertThat(explain(first).reasons()).extracting(Reason::cause).containsExactly(Cause.FINISHED);
        assertThat(admin().explain(-1)).isEmpty();
    }

    @Test
    void namesTheTaskThatHoldsTheKey() {
        long retried = ext.varde().push(Singular.class, "k", "fail").taskId();
        ext.tester().step(Singular.class);
        assertThat(explain(retried).reasons()).extracting(Reason::cause).containsExactly(Cause.SCHEDULED);
        assertThat(explain(retried).reasons().getFirst().message()).startsWith("It has failed 1 time, and is tried again at ");

        long next = ext.varde().push(Singular.class, "k", "ok").taskId();
        assertThat(explain(next).reasons()).extracting(Reason::cause, Reason::taskId)
            .containsExactly(tuple(Cause.KEY_RETRYING, retried));

        ext.advanceClock(Duration.ofMinutes(10));
        ext.tester().step(Singular.class);
        assertThat(explain(retried).reasons().getFirst().message()).startsWith("It failed for good at ").endsWith("no luck");
        assertThat(explain(next).reasons()).extracting(Reason::cause, Reason::taskId)
            .containsExactly(tuple(Cause.KEY_DEAD_LETTER, retried));

        long aside = ext.varde().push(Singular.class, "s", "aside").taskId();
        ext.tester().step(Singular.class);
        long behind = ext.varde().push(Singular.class, "s", "ok").taskId();
        long last = ext.varde().push(Singular.class, "s", "ok").taskId();
        assertThat(explain(behind).reasons()).extracting(Reason::message)
            .containsExactly("Task " + aside + " of the same key is suspended, which blocks the key: ask Kari");
        assertThat(explain(last).reasons()).extracting(Reason::cause).containsExactly(Cause.KEY_SUSPENDED, Cause.KEY_QUEUE);
    }

    @Test
    void tellsWhereATaskRunsAndWhatWaitsForIt() {
        long fifo = ext.varde().push(Fifo.class, "a", "wait").taskId();
        long singular = ext.varde().push(Singular.class, "k", "wait").taskId();
        long fair = ext.varde().push(Fair.class, "k", "wait").taskId();
        Varde.Builder builder = Varde.builder(ext.dataSource()).nodeName("worker").migrateSchema(false);
        handlers(builder);
        try (Varde worker = builder.build()) {
            worker.start();
            for (long task : new long[] {fifo, singular, fair}) {
                await(() -> explain(task).reasons().getFirst().cause() == Cause.RUNNING);
                assertThat(explain(task).reasons()).containsExactly(new Reason(Cause.RUNNING, "Node worker runs it, attempt 1", null, null));
            }
            long nextFifo = worker.push(Fifo.class, "b", "ok").taskId();
            assertThat(worker.admin().explain(nextFifo).orElseThrow().reasons()).containsExactly(new Reason(Cause.NODE_BUSY,
                "This node runs as many tasks of the topic as its concurrency allows: 1", null, null));
            assertThat(explain(worker.push(Singular.class, "k", "ok").taskId()).reasons())
                .containsExactly(new Reason(Cause.KEY_RUNNING, "Task " + singular + " of the same key runs on node worker", singular, null));
            assertThat(explain(worker.push(Fair.class, "k", "ok").taskId()).reasons()).containsExactly(new Reason(Cause.KEY_LIMIT,
                "As many tasks of the same key run as maxConcurrencyPerKey allows: 1", null, null));
            release.countDown();
            await(() -> explain(nextFifo).reasons().getFirst().cause() == Cause.FINISHED);
        }
    }

    @Test
    void namesWhatIsMissingWhenNoNodeCanTakeATask() throws SQLException {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            long waiting;
            long running;
            try (Varde node = Varde.builder(db.dataSource()).migrateSchema(false).nodeName("gone").build()) {
                node.start();
                waiting = node.push(Elsewhere.class, "a", "ok").taskId();
                running = node.push(Elsewhere.class, "b", "ok").taskId();
            }
            try (Connection conn = db.dataSource().getConnection(); Statement st = conn.createStatement()) {
                st.execute("UPDATE varde.run_queue SET claims = 1, node_id = (SELECT id FROM varde.node) WHERE task_id = " + running);
            }
            try (Varde admin = Varde.builder(db.dataSource()).build()) {
                assertThat(admin.admin().explain(waiting).orElseThrow().reasons()).extracting(Reason::cause, Reason::message)
                    .containsExactly(tuple(Cause.NO_NODE, "No node that runs tasks is running"));
                assertThat(admin.admin().explain(running).orElseThrow().reasons()).extracting(Reason::cause, Reason::message)
                    .containsExactly(tuple(Cause.NODE_LOST, "Node gone had it and stopped, so another node takes it over"));

                try (Varde other = Varde.builder(db.dataSource()).nodeName("other").build()) {
                    other.start();
                    assertThat(admin.admin().explain(waiting).orElseThrow().reasons()).extracting(Reason::cause)
                        .containsExactly(Cause.NO_HANDLER);
                }
                admin.admin().topic(Elsewhere.class).pause();
                try (Varde other = Varde.builder(db.dataSource()).handler((Elsewhere) _ -> Decision.success()).build()) {
                    other.start();
                    assertThat(admin.admin().explain(waiting).orElseThrow().reasons()).extracting(Reason::cause)
                        .containsExactly(Cause.TOPIC_PAUSED, Cause.NOT_HANDLED_HERE);
                }
            }
        }
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("waited too long").isLessThan(deadline);
            LockSupport.parkNanos(5_000_000);
        }
    }
}
