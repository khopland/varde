package io.github.khopland.varde.junit;


import io.github.khopland.varde.QueueState;
import io.github.khopland.varde.QueuedTask;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TopicScope;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tasks that save how far they have come, and go on from there. */
class LongTaskTest {

    private static final int ROWS = 10;

    static final TopicRef<String> IMPORT_TOPIC = TopicRef.of("long-import", String.class);

    static final TopicRef<String> FOLLOW_UP_TOPIC = TopicRef.of("long-follow-up", String.class);

    @FunctionalInterface
    private interface Body {
        Decision handle(Task<String> task) throws Exception;
    }

    private record ImportHandler(AtomicReference<Body> body) implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return IMPORT_TOPIC; }
        @Override
        public void configure(TopicOptions.Builder options) {
            options.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1)).attempts(3).withJitter(0.0));
        }

        @Override
        public Decision handle(Task<String> task) throws Exception {
            return body.get().handle(task);
        }
    }

    private static final class FollowUpHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return FOLLOW_UP_TOPIC; }
        private final List<String> seen = new CopyOnWriteArrayList<>();

        @Override
        public Decision handle(Task<String> task) {
            seen.add(task.identifier());
            return Decision.success();
        }
    }

    private final AtomicReference<Body> body = new AtomicReference<>();
    private final FollowUpHandler followUps = new FollowUpHandler();
    /** The cursor that each attempt started with. */
    private final List<String> started = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b.handler(new ImportHandler(body)).handler(followUps));

    @BeforeEach
    void table() throws SQLException {
        execute("CREATE TABLE IF NOT EXISTS imported (n int NOT NULL)");
        execute("TRUNCATE imported");
    }

    private static void insert(Connection conn, int row) throws SQLException {
        try (PreparedStatement insert = conn.prepareStatement("INSERT INTO imported VALUES (?)")) {
            insert.setInt(1, row);
            insert.executeUpdate();
        }
    }

    /** Stages what one row does: something in the database, and a follow-up. */
    private static void stage(Task<String> task, int row) {
        task.onCommit(conn -> insert(conn, row));
        task.push(FOLLOW_UP_TOPIC, "row-" + row, "x");
    }

    private int start(Task<String> task) {
        String cursor = task.cursor();
        started.add(String.valueOf(cursor));
        return cursor == null ? 0 : Integer.parseInt(cursor);
    }

    private void execute(String sql) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private List<Integer> imported() throws SQLException {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT n FROM imported ORDER BY n")) {
            List<Integer> rows = new ArrayList<>();
            while (rs.next()) {
                rows.add(rs.getInt(1));
            }
            return rows;
        }
    }

    private void assertEachRowDoneOnce() throws SQLException {
        assertThat(imported()).containsExactlyElementsOf(IntStream.range(0, ROWS).boxed().toList());
        assertThat(followUps.seen).containsExactlyInAnyOrderElementsOf(
            IntStream.range(0, ROWS).mapToObj(row -> "row-" + row).toList());
    }

    private long push() {
        return ext.varde().push(TaskDraft.of(IMPORT_TOPIC, "file", "x")).taskId();
    }

    @Test
    void aNodeThatShutsDownHandsTheTaskOverAndAnotherGoesOnFromTheCursor() throws Exception {
        CountDownLatch third = new CountDownLatch(1);
        CountDownLatch closing = new CountDownLatch(1);
        AtomicReference<Body> first = new AtomicReference<>(task -> {
            for (int row = start(task); row < ROWS; row++) {
                assertThat(task.isShuttingDown()).isFalse();
                stage(task, row);
                task.saveCursor(Integer.toString(row + 1));
                if (row == 2) {
                    third.countDown();
                    closing.await();
                    while (!task.isShuttingDown()) {
                        Thread.onSpinWait();
                    }
                    return Decision.later(Duration.ZERO);
                }
            }
            return Decision.success();
        });
        body.set(task -> {
            for (int row = start(task); row < ROWS; row++) {
                stage(task, row);
                task.saveCursor(Integer.toString(row + 1));
            }
            return Decision.success();
        });
        ext.tester().setManualProcessing(true); // the task is for the other node first
        try (Varde other = Varde.builder(ext.dataSource()).nodeName("other")
                .defaultRetention(Retention.allOutcomes(Duration.ofDays(7))).handler(new ImportHandler(first)).build()) {
            other.start();
            push();
            assertThat(third.await(20, TimeUnit.SECONDS)).isTrue();
            closing.countDown();
        }

        QueuedTask waiting = ext.varde().admin().topic(IMPORT_TOPIC)
            .queuedTasks(QueueState.READY, 0, 10).getFirst();
        assertThat(waiting.failures()).isZero();
        assertThat(imported()).containsExactly(0, 1, 2);

        ext.tester().drain(IMPORT_TOPIC);
        ext.tester().drain(FOLLOW_UP_TOPIC);
        assertThat(started).containsExactly("null", "3");
        assertEachRowDoneOnce();
    }

    @Test
    void aFailedAttemptKeepsWhatItSavedAndLosesWhatCameAfter() throws Exception {
        body.set(task -> {
            for (int row = start(task); row < ROWS; row++) {
                stage(task, row);
                if (started.size() == 1 && row == 5) {
                    throw new IllegalStateException("boom");
                }
                if (row % 2 == 1) {
                    task.saveCursor(Integer.toString(row + 1));
                }
            }
            return Decision.success();
        });
        push();
        ext.tester().drain(IMPORT_TOPIC);
        ext.tester().drain(FOLLOW_UP_TOPIC);

        assertThat(started).containsExactly("null", "4");
        assertEachRowDoneOnce();
    }

    @Test
    void whatComesAfterTheLastCursorCommitsWithTheSuccess() throws Exception {
        body.set(task -> {
            for (int row = 0; row < ROWS; row++) {
                stage(task, row);
                if (row == 6) {
                    task.saveCursor("7");
                    assertThat(imported()).hasSize(7);
                }
            }
            assertThat(task.cursor()).isNull();
            return Decision.success();
        });
        push();
        ext.tester().drain(IMPORT_TOPIC);
        ext.tester().drain(FOLLOW_UP_TOPIC);
        assertEachRowDoneOnce();
    }

    @Test
    void anAttemptThatHasLostTheTaskSavesNothing() throws Exception {
        List<Throwable> thrown = new CopyOnWriteArrayList<>();
        long id = push(() -> body.set(task -> {
            stage(task, 0);
            execute("UPDATE varde.run_queue SET claims = claims + 1 WHERE task_id = " + task.id()); // as if claimed again
            try {
                task.saveCursor("1");
            } catch (VardeException e) {
                thrown.add(e);
                execute("UPDATE varde.run_queue SET claims = claims - 1 WHERE task_id = " + task.id());
            }
            return Decision.deadLetter(new IllegalStateException("done looking"));
        }));
        ext.tester().drain(IMPORT_TOPIC);

        assertThat(thrown).singleElement().satisfies(e -> assertThat(e).hasMessageContaining("no longer owned"));
        assertThat(imported()).isEmpty();
        ext.tester().drain(FOLLOW_UP_TOPIC);
        assertThat(followUps.seen).isEmpty();
        assertThat(cursorOf(id)).isNull();
    }

    private long push(Runnable first) {
        first.run();
        return push();
    }

    private String cursorOf(long id) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT system_meta ->> 'cursor' FROM varde.task_outcome WHERE task_id = " + id)) {
            assertThat(rs.next()).isTrue();
            return rs.getString(1);
        }
    }

    @Test
    void aFailingHookSavesNothingAndEverythingStillWaits() throws Exception {
        body.set(task -> {
            boolean[] fail = {true};
            stage(task, 0);
            task.onCommit(conn -> {
                task.push(FOLLOW_UP_TOPIC, "from-the-hook", "x");
                if (fail[0]) {
                    throw new IllegalStateException("not now");
                }
            });
            assertThatThrownBy(() -> task.saveCursor("1")).isInstanceOf(IllegalStateException.class).hasMessage("not now");
            assertThat(imported()).isEmpty();
            fail[0] = false;
            task.saveCursor("1");
            assertThat(imported()).containsExactly(0);
            return Decision.success();
        });
        push();
        ext.tester().drain(IMPORT_TOPIC);
        ext.tester().drain(FOLLOW_UP_TOPIC);
        VardeAssertions.assertThat(ext).task(IMPORT_TOPIC, "file").succeeded();
        assertThat(imported()).containsExactly(0);
        assertThat(followUps.seen).containsExactlyInAnyOrder("row-0", "from-the-hook");
    }

    @Test
    void aCursorCannotBeSavedInAHookNorAfterTheAttempt() {
        List<Throwable> thrown = new CopyOnWriteArrayList<>();
        AtomicReference<Task<String>> kept = new AtomicReference<>();
        body.set(task -> {
            kept.set(task);
            assertThatThrownBy(() -> task.saveCursor("a\0b")).isInstanceOf(IllegalArgumentException.class);
            for (String cursor : List.of("1", "2")) {
                task.onCommit(_ -> {
                    try {
                        task.saveCursor("inside");
                    } catch (IllegalStateException e) {
                        thrown.add(e);
                    }
                });
                if (cursor.equals("1")) {
                    task.saveCursor(cursor);
                }
            }
            return Decision.success();
        });
        push();
        ext.tester().drain(IMPORT_TOPIC);
        VardeAssertions.assertThat(ext).task(IMPORT_TOPIC, "file").succeeded();
        assertThat(thrown).hasSize(2).allSatisfy(e -> assertThat(e).hasMessageContaining("inside a task.onCommit hook"));
        assertThatThrownBy(() -> kept.get().saveCursor("late")).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aRevivedTaskGoesOnUnlessItsPayloadChangedAndAReplayedOneStartsOver() {
        body.set(task -> {
            start(task);
            if ("ok".equals(task.payload())) {
                task.saveCursor("9");
                return Decision.success();
            }
            task.saveCursor("4");
            return Decision.deadLetter(new IllegalStateException("bad"));
        });
        VardeAdmin admin = ext.varde().admin();
        long first = push();
        ext.tester().drain(IMPORT_TOPIC);
        admin.tasks(first).revive();
        ext.tester().drain(IMPORT_TOPIC);
        assertThat(started).containsExactly("null", "4");

        long second = ext.tester().task(IMPORT_TOPIC, "file").taskId();
        long edited = admin.reviveWithPayload(IMPORT_TOPIC, second, "ok").orElseThrow();
        ext.tester().drain(IMPORT_TOPIC);
        assertThat(started).containsExactly("null", "4", "null");

        assertThat(admin.replay(edited)).isPresent();
        ext.tester().drain(IMPORT_TOPIC);
        assertThat(started).containsExactly("null", "4", "null", "null");
    }

    /** A task that loses its node five times becomes a dead letter, but not if it came further each time. */
    @Test
    void onlyATaskThatGetsNoFurtherIsInACrashLoop() throws Exception {
        List<Integer> requeues = new CopyOnWriteArrayList<>();
        body.set(task -> {
            execute("UPDATE varde.run_queue SET lease_requeues = 4 WHERE task_id = " + task.id());
            task.saveCursor("1");
            requeues.add(requeues(task));
            execute("UPDATE varde.run_queue SET lease_requeues = 4 WHERE task_id = " + task.id());
            task.saveCursor("1");
            requeues.add(requeues(task));
            return Decision.success();
        });
        push();
        ext.tester().drain(IMPORT_TOPIC);
        assertThat(requeues).containsExactly(0, 4);
    }

    private int requeues(Task<String> task) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT lease_requeues FROM varde.run_queue WHERE task_id = " + task.id())) {
            assertThat(rs.next()).isTrue();
            return rs.getInt(1);
        }
    }

    @Test
    void theTestTaskPlaysAlong() {
        TestTask<String> task = TestTask.of(IMPORT_TOPIC, "file", "x").withCursor("3").withBatchId(7L);
        assertThat(task.cursor()).isEqualTo("3");
        VardeAssertions.assertThat(task).hasNoSavedCursor();
        assertThat(task.isShuttingDown()).isFalse();
        task.saveCursor("4");
        task.requestShutdown();
        assertThat(task.cursor()).isEqualTo("3");
        VardeAssertions.assertThat(task).savedCursor("4");
        assertThatThrownBy(() -> VardeAssertions.assertThat(task).isCompleted()).isInstanceOf(AssertionError.class);
        task.complete();
        VardeAssertions.assertThat(task).isCompleted();
        List<TopicScope.ScopedAction<RuntimeException>> late = List.of(task::complete, () -> task.saveCursor("5"),
            () -> task.onCommit(_ -> {}), () -> task.push(FOLLOW_UP_TOPIC, "late", "x"), () -> task.once("late", String.class, () -> "x"));
        assertThat(late).allSatisfy(call -> assertThatThrownBy(call::run).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("after task.complete()"));
        assertThat(task.isShuttingDown()).isTrue();
    }
}
