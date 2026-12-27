package io.github.khopland.varde.junit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The kit must find what is wrong with handlers that are wrong on purpose, and nothing in those that are right. */
class CrashTestTest {

    @FunctionalInterface
    interface Code {
        Decision run(Task<String> task) throws Exception;
    }

    interface Gateway {
        void charge(String key);
    }

    /** Charges as often as it is asked to, like a system that knows no idempotency keys. */
    static final class CountingGateway implements Gateway {
        final Map<String, Integer> charges = new ConcurrentHashMap<>();

        @Override
        public void charge(String key) {
            charges.merge(key, 1, Integer::sum);
        }

        int of(String key) {
            return charges.getOrDefault(key, 0);
        }
    }

    static final TopicRef<String> PAY = TopicRef.of("pay", String.class);
    static final TopicRef<String> RECEIPT = TopicRef.of("receipt", String.class);
    static final TopicRef<String> BULK = TopicRef.of("bulk", String.class);

    static final class PayTopic implements TopicHandler<String> {
        final AtomicReference<Code> code = new AtomicReference<>(_ -> Decision.success());

        @Override
        public TopicRef<String> topic() {
            return PAY;
        }

        @Override
        public Decision handle(Task<String> task) throws Exception {
            return code.get().run(task);
        }
    }

    static final class ReceiptTopic implements TopicHandler<String> {
        final AtomicReference<Code> code = new AtomicReference<>(_ -> Decision.success());

        @Override
        public TopicRef<String> topic() {
            return RECEIPT;
        }

        @Override
        public Decision handle(Task<String> task) throws Exception {
            return code.get().run(task);
        }
    }

    static final class BulkTopic implements BatchTopicHandler<String> {
        final AtomicReference<Code> code = new AtomicReference<>(_ -> Decision.success());

        @Override
        public TopicRef<String> topic() {
            return BULK;
        }

        @Override
        public Map<Long, Decision> handle(List<Task<String>> tasks) throws Exception {
            Map<Long, Decision> decisions = new HashMap<>();
            for (Task<String> task : tasks) {
                decisions.put(task.id(), code.get().run(task));
            }
            return decisions;
        }
    }

    private final PayTopic pay = new PayTopic();
    private final ReceiptTopic receipt = new ReceiptTopic();
    private final BulkTopic bulk = new BulkTopic();
    private final CountingGateway counting = new CountingGateway();
    private final Gateway gateway = CrashPoints.wrap(Gateway.class, counting);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b.handler(pay).handler(receipt).handler(bulk));

    @BeforeEach
    void createTable() throws SQLException {
        execute(ext.dataSource(), "CREATE TABLE payment (id bigint GENERATED ALWAYS AS IDENTITY, key text NOT NULL)");
        execute(ext.dataSource(), "CREATE TABLE once_payment (key text PRIMARY KEY)");
    }

    private static void execute(DataSource dataSource, String sql, String... args) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            execute(connection, sql, args);
        }
    }

    private static void execute(Connection connection, String sql, String... args) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                statement.setString(i + 1, args[i]);
            }
            statement.execute();
        }
    }

    private int payments(String key) throws SQLException {
        try (Connection connection = ext.dataSource().getConnection();
             PreparedStatement statement = connection.prepareStatement("SELECT count(*) FROM payment WHERE key = ?")) {
            statement.setString(1, key);
            try (ResultSet rows = statement.executeQuery()) {
                rows.next();
                return rows.getInt(1);
            }
        }
    }

    private static TaskDraft<String> draft(int run) {
        return TaskDraft.of(PAY, "order-" + run, "order-" + run);
    }

    private CrashReport crashPay() {
        return ext.tester().assertSurvivesEveryCrash(CrashTestTest::draft,
            run -> assertThat(payments("order-" + run)).as("payments").isEqualTo(1));
    }

    // ---- handlers that are right ----

    @Test
    void aHandlerThatWritesInItsCommitSurvives() {
        pay.code.set(task -> {
            task.onCommit(connection -> execute(connection, "INSERT INTO payment (key) VALUES (?)", task.identifier()));
            return Decision.success();
        });

        CrashReport report = crashPay();

        assertThat(report.points()).extracting(CrashReport.Point::place).containsExactly(
            "before INSERT INTO payment (key) VALUES (?)", "after INSERT INTO payment (key) VALUES (?)", "before the commit of the task");
        assertThat(report.points().getFirst().code()).startsWith("CrashTestTest.").contains("CrashTestTest.java:");
        assertThat(report.tested()).containsExactly(1, 2, 3);
        assertThat(report.skipped()).isEmpty();
    }

    @Test
    void anIdempotentHandlerWithATransactionOfItsOwnSurvives() {
        pay.code.set(task -> {
            try (Connection connection = ext.dataSource().getConnection()) {
                connection.setAutoCommit(false);
                execute(connection, "INSERT INTO once_payment VALUES (?) ON CONFLICT DO NOTHING", task.identifier());
                execute(connection, "DELETE FROM payment WHERE key = ?", task.identifier());
                execute(connection, "INSERT INTO payment (key) VALUES (?)", task.identifier());
                connection.commit();
                connection.setAutoCommit(true);
            }
            return Decision.success();
        });

        assertThat(crashPay().points()).extracting(CrashReport.Point::place).hasSize(9)
            .contains("before a commit", "after a commit");
    }

    @Test
    void savedCursorsAndStepsArePoints() {
        pay.code.set(task -> {
            task.once("charge", TypeRef.of(String.class), () -> {
                execute(ext.dataSource(), "INSERT INTO payment (key) SELECT ? WHERE NOT EXISTS (SELECT FROM payment WHERE key = ?)",
                    task.identifier(), task.identifier());
                return "done";
            });
            if (task.cursor() == null) {
                task.saveCursor("page-1");
            }
            return Decision.success();
        });

        assertThat(crashPay().points()).extracting(CrashReport.Point::place).contains(
            "before the action of once(\"charge\")", "after the action of once(\"charge\"), before its result was saved",
            "after the result of once(\"charge\") was saved", "before saveCursor(\"page-1\")", "after saveCursor(\"page-1\")");
    }

    @Test
    void aTaskThatFailsOnceIsCrashedInBothAttempts() {
        Map<String, Integer> attempts = new ConcurrentHashMap<>();
        pay.code.set(task -> {
            CrashPoints.mark("start");
            if (task.failures() == 0) {
                throw new IllegalStateException("not yet");
            }
            attempts.merge(task.identifier(), 1, Integer::sum);
            return Decision.success();
        });

        CrashReport report = ext.tester().assertSurvivesEveryCrash(CrashTestTest::draft,
            run -> assertThat(attempts.get("order-" + run)).isBetween(1, 2));

        assertThat(report.points()).extracting(CrashReport.Point::attempt).containsExactly(1, 1, 2, 2);
    }

    // ---- handlers that are wrong ----

    @Test
    void findsAWriteThatIsNotPartOfTheCommit() {
        pay.code.set(task -> {
            execute(ext.dataSource(), "INSERT INTO payment (key) VALUES (?)", task.identifier());
            return Decision.success();
        });

        assertThatThrownBy(this::crashPay).isInstanceOf(AssertionError.class)
            .hasMessageContainingAll("The task does not survive 2 of 3 crashes",
                "point 2, after INSERT INTO payment (key) VALUES (?), at CrashTestTest.",
                "point 3, before the commit of the task (attempt 1 of task 'order-4' on ", "[payments]", "crashTest().only(2)");
        assertThatThrownBy(() -> ext.tester().crashTest().only(2).assertTask(CrashTestTest::draft,
            run -> assertThat(payments("order-" + run)).isEqualTo(1))).hasMessageContaining("1 of 1 crashes (3 points)");
    }

    /** Only a crash between the two statements shows it, so {@code assertIdempotent} does not. */
    @Test
    void findsAGapBetweenTwoWritesThatIsClosedWhenTheHandlerIsDone() {
        pay.code.set(task -> {
            int begun;
            try (Connection connection = ext.dataSource().getConnection();
                 PreparedStatement statement = connection.prepareStatement(
                     "INSERT INTO once_payment VALUES (?) ON CONFLICT DO NOTHING")) {
                statement.setString(1, task.identifier());
                begun = statement.executeUpdate();
            }
            if (begun == 1) { // else an earlier attempt has done it, or so it thinks
                execute(ext.dataSource(), "INSERT INTO payment (key) VALUES (?)", task.identifier());
            }
            return Decision.success();
        });
        ext.tester().assertIdempotent(PAY, "simple", "simple", () -> assertThat(payments("simple")).isEqualTo(1));

        assertThatThrownBy(this::crashPay).hasMessageContainingAll("2 of 5 crashes", "point 2, after INSERT INTO once_payment",
            "point 3, before INSERT INTO payment");
    }

    @Test
    void findsATaskThatCannotRunAgain() {
        pay.code.set(task -> {
            execute(ext.dataSource(), "INSERT INTO once_payment VALUES (?)", task.identifier());
            return Decision.success();
        });

        assertThatThrownBy(() -> ext.tester().assertSurvivesEveryCrash(CrashTestTest::draft, _ -> {}))
            .hasMessageContainingAll("It is dead_letter: ", "duplicate key", "but without a crash it is succeeded");
    }

    @Test
    void findsACallToAnotherSystemThatIsMadeTwice() {
        pay.code.set(task -> {
            gateway.charge(task.identifier());
            return Decision.success();
        });

        assertThatThrownBy(() -> ext.tester().assertSurvivesEveryCrash(CrashTestTest::draft,
            run -> assertThat(counting.of("order-" + run)).isEqualTo(1)))
            .hasMessageContainingAll("2 of 3 crashes", "after Gateway.charge(…), at CrashTestTest.");
    }

    @Test
    void aHandlerThatSwallowsTheCrashStillDies() {
        pay.code.set(task -> {
            try {
                gateway.charge(task.identifier());
            } catch (Throwable t) {
                // A dead node could not do any of this
                try {
                    execute(ext.dataSource(), "INSERT INTO payment (key) VALUES (?)", task.identifier());
                } catch (Throwable _) {
                    // nor get this far
                }
                try (Connection connection = ext.dataSource().getConnection()) {
                    gateway.charge(task.identifier());
                } catch (Throwable _) {
                    // nor here
                }
            }
            return Decision.success();
        });

        assertThatThrownBy(() -> ext.tester().assertSurvivesEveryCrash(CrashTestTest::draft, run -> {
            assertThat(payments("order-" + run)).as("payments").isZero();
            assertThat(counting.of("order-" + run)).as("charges").isEqualTo(1);
        })).hasMessageContaining("[charges]").hasMessageNotContaining("[payments]").hasMessageNotContaining("point 1,");
    }

    /** What is open when the node dies must not be committed by the code that tidies up after it. */
    @Test
    void anOpenTransactionRollsBack() {
        pay.code.set(task -> {
            try (Connection connection = ext.dataSource().getConnection()) {
                connection.setAutoCommit(false);
                try {
                    execute(connection, "INSERT INTO payment (key) VALUES (?)", task.identifier());
                    CrashPoints.mark("still open");
                    connection.commit();
                } finally {
                    connection.setAutoCommit(true);
                }
            }
            return Decision.success();
        });

        // The crash after the commit and the one before the task's leave two rows, and the others one
        assertThatThrownBy(this::crashPay).hasMessageContainingAll("after a commit", "before the commit of the task")
            .hasMessageContaining("2 of 6 crashes").hasMessageNotContaining("still open");
    }

    @Test
    void aBatchHandlerIsCrashedToo() {
        bulk.code.set(task -> {
            execute(ext.dataSource(), "INSERT INTO payment (key) VALUES (?)", task.identifier());
            return Decision.success();
        });

        assertThatThrownBy(() -> ext.tester().assertSurvivesEveryCrash(run -> TaskDraft.of(BULK, "bulk-" + run, "x"),
            run -> assertThat(payments("bulk-" + run)).isEqualTo(1))).hasMessageContaining("2 of 3 crashes");
    }

    @Test
    void threadsOfTheHandlerAreCrashedToo() {
        pay.code.set(task -> {
            TopicScope.Context context = TopicScope.capture();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread thread = Thread.ofVirtual().start(context.wrap(() -> {
                try {
                    execute(ext.dataSource(), "INSERT INTO payment (key) VALUES (?)", task.identifier());
                } catch (Throwable t) {
                    failure.set(t);
                }
            }));
            thread.join();
            return failure.get() == null ? Decision.success() : Decision.retry(failure.get());
        });

        assertThatThrownBy(this::crashPay).hasMessageContaining("2 of 3 crashes");
    }

    // ---- scenarios ----

    @Test
    void aScenarioCrashesTheTasksOfAllTopics() {
        pay.code.set(task -> {
            ext.varde().push(RECEIPT, task.identifier(), "x");
            return Decision.success();
        });
        receipt.code.set(task -> {
            gateway.charge(task.identifier());
            return Decision.success();
        });

        assertThatThrownBy(() -> ext.tester().crashTest().assertScenario(run -> {
            ext.varde().push(draft(run));
            ext.tester().drain(PAY);
            ext.tester().drain(RECEIPT);
        }, run -> assertThat(counting.of("order-" + run)).isEqualTo(1)))
            .hasMessageContainingAll("The scenario does not survive 2 of 4 crashes", "point 3, after Gateway.charge(…)");
    }

    // ---- limits and mistakes ----

    @Test
    void triesNoMoreThanTheMostPoints() {
        AtomicInteger runs = new AtomicInteger();
        pay.code.set(_ -> {
            IntStream.range(0, 99).forEach(i -> CrashPoints.mark("step " + i));
            return Decision.success();
        });

        CrashReport report = ext.tester().crashTest().maxPoints(4).assertTask(CrashTestTest::draft, _ -> runs.incrementAndGet());

        assertThat(report.points()).hasSize(100);
        assertThat(report.tested()).containsExactly(1, 34, 67, 100);
        assertThat(report.skipped()).hasSize(96);
        assertThat(runs).hasValue(5);
        assertThat(report.toString()).startsWith("Crashed at 4 of 100 points").contains("  skipped point 2, at \"step 1\"");
    }

    @Test
    void spreadsThePointsEvenly() {
        assertThat(CrashTest.spread(3, 50)).containsExactly(1, 2, 3);
        assertThat(CrashTest.spread(10, 1)).containsExactly(1);
        assertThat(CrashTest.spread(1_000, 50)).hasSize(50).doesNotHaveDuplicates().startsWith(1).endsWith(1_000);
        assertThat(CrashTest.spread(51, 50)).hasSize(50).doesNotHaveDuplicates().startsWith(1).endsWith(51);
    }

    @Test
    void saysWhenTheTestIsBrokenWithoutACrash() {
        assertThatThrownBy(() -> ext.tester().assertSurvivesEveryCrash(CrashTestTest::draft, _ -> assertThat(1).isEqualTo(2)))
            .hasMessageContaining("The task fails without any crash");
        assertThatThrownBy(() -> ext.tester().assertSurvivesEveryCrash(_ -> TaskDraft.of(PAY, "same", "x"), _ -> {}))
            .hasMessageContaining("Make the identifier from the number of the run");
        assertThatThrownBy(() -> ext.tester().crashTest().only(9).assertTask(CrashTestTest::draft, _ -> {}))
            .hasMessageContaining("has only 1 points");
        assertThatThrownBy(() -> ext.tester().crashTest().assertScenario(_ -> {}, _ -> {})).hasMessageContaining("has run no task");
        pay.code.set(_ -> Decision.deadLetter(new IllegalStateException("broken")));
        assertThatThrownBy(() -> ext.tester().assertSurvivesEveryCrash(CrashTestTest::draft, _ -> {}))
            .hasMessageContainingAll("fails without any crash", "dead_letter", "broken");
    }

    @Test
    void marksDoNothingOutsideOfATest() throws Exception {
        CrashPoints.mark("nowhere");
        assertThat(CrashPoints.call("nowhere", () -> 42)).isEqualTo(42);
        assertThatThrownBy(() -> CrashPoints.wrap(CountingGateway.class, counting)).hasMessageContaining("not an interface");
        pay.code.set(task -> {
            CrashPoints.mark("no test runs");
            gateway.charge(task.identifier());
            return Decision.success();
        });
        ext.varde().push(PAY, "plain", "x");
        ext.tester().drain(PAY);
        ext.tester().assertSucceeded(PAY, "plain");
        assertThat(counting.of("plain")).isEqualTo(1);
    }

    @Test
    void aDataSourceOfTheApplicationCanBeObserved() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase database = EmbeddedVardePostgres.createDatabase()) {
            org.postgresql.ds.PGSimpleDataSource plain = new org.postgresql.ds.PGSimpleDataSource();
            plain.setUrl(database.dataSource().getJdbcUrl());
            plain.setUser("postgres");
            DataSource observed = CrashPoints.observe(plain);
            execute(observed, "CREATE TABLE payment (key text)");
            pay.code.set(task -> {
                execute(observed, "INSERT INTO payment VALUES (?)", task.identifier());
                return Decision.success();
            });
            try (Varde varde = Varde.builder(observed).handler(pay).build()) {
                varde.start();
                try (VardeTester tester = VardeTester.of(varde)) {
                    assertThat(tester.assertSurvivesEveryCrash(CrashTestTest::draft, _ -> {}).points()).hasSize(3);
                }
            }
        }
    }
}
