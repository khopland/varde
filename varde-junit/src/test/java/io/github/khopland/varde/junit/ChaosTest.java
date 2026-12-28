package io.github.khopland.varde.junit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.RetryPolicy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.opentest4j.TestAbortedException;

class ChaosTest {

    private static final int TASKS = 12;

    @FunctionalInterface
    interface Code {
        Decision run(Task<String> task) throws Exception;
    }

    static final TopicRef<String> CHAOS = TopicRef.of("chaos", String.class);

    static final class ChaosTopic implements TopicHandler<String> {
        final AtomicReference<Code> code = new AtomicReference<>(_ -> Decision.success());

        @Override
        public TopicRef<String> topic() {
            return CHAOS;
        }

        @Override
        public void configure(TopicOptions.Builder options) {
            options.concurrency(1).batchSize(1).retryPolicy(RetryPolicy.none());
        }

        @Override
        public Decision handle(Task<String> task) throws Exception {
            return code.get().run(task);
        }
    }

    private final ChaosTopic topic = new ChaosTopic();
    private final Map<String, Integer> runs = new ConcurrentHashMap<>();
    private final Queue<String> order = new ConcurrentLinkedQueue<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b.handler(topic));

    @BeforeEach
    void createTable() throws SQLException {
        try (Connection connection = ext.dataSource().getConnection()) {
            insert(connection, "CREATE TABLE payment (id bigint GENERATED ALWAYS AS IDENTITY, key text NOT NULL)");
        }
    }

    private static void insert(Connection connection, String sql, String... args) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                statement.setString(i + 1, args[i]);
            }
            statement.execute();
        }
    }

    private List<String> payments() throws SQLException {
        List<String> keys = new java.util.ArrayList<>();
        try (Connection connection = ext.dataSource().getConnection();
             PreparedStatement statement = connection.prepareStatement("SELECT key FROM payment ORDER BY key");
             ResultSet rows = statement.executeQuery()) {
            while (rows.next()) {
                keys.add(rows.getString(1));
            }
        }
        return keys;
    }

    private static List<String> keys() {
        return IntStream.range(10, 10 + TASKS).mapToObj(i -> "order-" + i).toList();
    }

    private ChaosReport run(Chaos chaos) {
        return ext.tester().withChaos(chaos, () -> {
            keys().forEach(key -> ext.varde().push(CHAOS, key, key));
            ext.tester().drain(CHAOS);
            ext.tester().assertNoDeadLetters();
            keys().forEach(key -> ext.tester().assertSucceeded(CHAOS, key));
            assertThat(payments()).isEqualTo(keys());
        });
    }

    private Decision payInCommit(Task<String> task) {
        runs.merge(task.identifier(), 1, Integer::sum);
        order.add(task.identifier());
        task.onCommit(connection -> insert(connection, "INSERT INTO payment (key) VALUES (?)", task.identifier()));
        return Decision.success();
    }

    private Decision payAtOnce(Task<String> task) throws SQLException {
        runs.merge(task.identifier(), 1, Integer::sum);
        try (Connection connection = ext.dataSource().getConnection()) {
            insert(connection, "INSERT INTO payment (key) VALUES (?)", task.identifier());
        }
        return Decision.success();
    }

    /** One attempt is all that the topic allows, so chaos must not use any up. */
    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3})
    void aHandlerThatIsRightSurvivesEverything(long seed) {
        topic.code.set(this::payInCommit);

        ChaosReport report = run(Chaos.seeded(seed).lostLeases(0.15).jdbcErrors(0.3));

        assertThat(report.injected()).isNotEmpty();
    }

    @Test
    void everyKindDoesSomething() {
        topic.code.set(this::payInCommit);

        assertThat(run(Chaos.seeded(5).nothing().duplicateDeliveries(1)).injected())
            .hasSize(2 * TASKS).allMatch(line -> line.startsWith("lost the commit"));
        assertThat(runs.values()).containsOnly(3);
    }

    @Test
    void lateTasksComeInAnotherOrder() {
        topic.code.set(this::payInCommit);

        assertThat(run(Chaos.seeded(5).nothing().lateStarts(0.7)).injected()).isNotEmpty()
            .allMatch(line -> line.startsWith("late by "));

        assertThat(order).containsExactlyInAnyOrderElementsOf(keys()).isNotEqualTo(keys());
    }

    @Test
    void lostLeasesInterruptWhatRuns() {
        topic.code.set(this::payInCommit);

        assertThat(run(Chaos.seeded(5).nothing().lostLeases(1)).injected()).hasSize(3)
            .allMatch(line -> line.startsWith("the node lost its lease"));
    }

    @Test
    void jdbcErrorsRollBackWhatTheyMeet() {
        topic.code.set(task -> {
            try (Connection connection = ext.dataSource().getConnection()) {
                connection.setAutoCommit(false);
                try {
                    insert(connection, "INSERT INTO payment (key) VALUES (?)", task.identifier());
                    insert(connection, "INSERT INTO payment (key) VALUES (?)", task.identifier() + "-b");
                } catch (SQLException e) {
                    assertThat(e.getSQLState()).isEqualTo("40P01");
                    assertThatThrownBy(() -> insert(connection, "SELECT 1")).isInstanceOf(SQLException.class)
                        .hasMessageContaining("can only roll back");
                    throw e;
                } finally {
                    connection.setAutoCommit(true);
                }
            }
            return Decision.success();
        });

        ChaosReport report = ext.tester().withChaos(Chaos.seeded(5).nothing().jdbcErrors(0.5), () -> {
            keys().forEach(key -> ext.varde().push(CHAOS, key, key));
            ext.tester().drain(CHAOS);
            ext.tester().assertNoDeadLetters();
            assertThat(payments()).hasSize(2 * TASKS).doesNotHaveDuplicates();
        });

        assertThat(report.injected()).isNotEmpty().allMatch(line -> line.startsWith("deadlock at JDBC call "));
    }

    /** A deadlock is no reason to give up, and a handler that does so must not get away with it. */
    @Test
    void findsAHandlerThatGivesUp() {
        topic.code.set(task -> {
            try {
                return payAtOnce(task);
            } catch (SQLException e) {
                return Decision.deadLetter(e);
            }
        });

        assertThatThrownBy(() -> run(Chaos.seeded(5).nothing().jdbcErrors(0.5))).isInstanceOf(AssertionError.class)
            .hasMessageContaining("deadlock detected (injected by chaos with seed 5)");
    }

    @Test
    void findsAHandlerThatPaysTwiceAndSaysHowToRepeatIt() {
        topic.code.set(this::payAtOnce);

        assertThatThrownBy(() -> run(Chaos.seeded(5))).isInstanceOf(AssertionError.class).hasMessageContainingAll(
            "Chaos with seed 5:\n", "lost the commit (attempt ", "To repeat it, use Chaos.seeded(5L) or -Dvarde.test.chaosSeed=5");
    }

    @Test
    void theSameSeedDoesTheSame() {
        topic.code.set(this::payInCommit);
        Chaos[] same = {Chaos.seeded(7).lostLeases(0), Chaos.seeded(7).lostLeases(0), Chaos.seeded(8).lostLeases(0)};

        List<List<String>> injected = java.util.Arrays.stream(same).map(chaos -> {
            ext.tester().reset();
            try (Connection connection = ext.dataSource().getConnection()) {
                insert(connection, "DELETE FROM payment");
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
            return run(chaos).injected();
        }).toList();

        // A seed doesn't decide which of two tasks runs first
        assertThat(injected.get(1)).isNotEmpty().containsExactlyInAnyOrderElementsOf(injected.get(0));
        assertThat(Set.copyOf(injected.get(2))).isNotEqualTo(Set.copyOf(injected.get(0)));
    }

    @Test
    void theSeedCanComeFromOutside() {
        System.setProperty(Chaos.SEED_PROPERTY, "99");
        try {
            assertThat(ext.tester().withChaos(Chaos.seeded(5), () -> {}).seed()).isEqualTo(99);
            assertThat(ext.tester().withChaos(Chaos.random(), () -> {}).toString()).isEqualTo("Chaos with seed 99 injected nothing");
        } finally {
            System.clearProperty(Chaos.SEED_PROPERTY);
        }
    }

    @Test
    void refusesWhatMakesNoSense() {
        assertThatThrownBy(() -> Chaos.seeded(1).jdbcErrors(1.5)).hasMessageContaining("between 0 and 1");
        assertThatThrownBy(() -> Chaos.seeded(1).lateStarts(1, Duration.ZERO)).hasMessageContaining("at least a millisecond");
        assertThatThrownBy(() -> ext.tester().withChaos(Chaos.seeded(1), () -> ext.tester().withChaos(Chaos.seeded(1), () -> {})))
            .hasMessageContaining("can't run in another");
        assertThatThrownBy(() -> ext.tester().withChaos(Chaos.seeded(1), () -> {
            throw new TestAbortedException("not here");
        })).isInstanceOf(TestAbortedException.class);
        assertThat(ext.tester().assertIdempotent(TaskDraft.of(CHAOS, "after", "x"), () -> {}).state()).isEqualTo("succeeded");
    }

    @Test
    void jitterOnlyTakesTime() {
        topic.code.set(this::payInCommit);
        assertThat(run(Chaos.seeded(5).nothing().jitter(Duration.ofMillis(2))).injected()).isEmpty();
    }
}
