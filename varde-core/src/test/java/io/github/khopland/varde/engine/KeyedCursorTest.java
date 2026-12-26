package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.TaskStore.Claim;
import io.github.khopland.varde.engine.TaskStore.Committed;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

/** What claims on keyed topics leave out while finished tasks pile up, and that they find it later. */
class KeyedCursorTest {

    private static final Duration FAST = Duration.ofMillis(1);
    private static final Duration SLOW = Duration.ofMillis(200);

    private static HikariDataSource ds;
    private static VardeEngine engine;
    private static long node;

    private final AtomicLong nanos = new AtomicLong();
    private final KeyedCursor cursor = new KeyedCursor(nanos::get);
    private int topic;
    private int ordering;
    /** Whether the last claim may have left out tasks. */
    private boolean passed;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(2);
        engine = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).build();
        try (Connection conn = ds.getConnection()) {
            node = engine.db.sql(Sql.load("node/register")).set("name", "n").set("topics", null).set("lease_ms", 600_000L)
                .list(conn, rs -> rs.getLong(1)).getFirst();
        }
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    @BeforeEach
    void emptyQueue() throws Exception {
        TestDb.update(ds, "DELETE FROM varde.run_queue");
    }

    @ParameterizedTest
    @EnumSource(names = { "SINGULAR", "FAIR" })
    void slowClaimsLeaveOutOldTasksButFindThemLater(Ordering ordering) throws Exception {
        useTopic(ordering);
        becomeSlow(1_000);
        assertThat(cursor.nanosUntilAll()).isEqualTo(SLOW.multipliedBy(10).toNanos());
        push(1_010, "a");
        push(500, "late");

        assertThat(claim(SLOW)).as("leaves out what is older").containsExactly(1_010L);
        assertThat(passed).isTrue();
        assertThat(cursor.startPoll()).isEqualTo(1_000L);
        nanos.addAndGet(SLOW.multipliedBy(9).toNanos());
        assertThat(claim(SLOW)).isEmpty();
        nanos.addAndGet(cursor.nanosUntilAll());
        assertThat(claim(SLOW)).as("looks at all after ten times as long as that took").containsExactly(500L);
        assertThat(passed).isFalse();
    }

    @ParameterizedTest
    @EnumSource(names = { "SINGULAR", "FAIR" })
    void aKeysTasksStayInOrder(Ordering ordering) throws Exception {
        useTopic(ordering);
        becomeSlow(1_000);
        push(1_010, "a");
        push(500, "a");

        assertThat(claim(SLOW, 1)).containsExactly(500L);
    }

    @Test
    void nothingIsLeftOutThatIsNewerThanTheOldestTaskThatWaits() throws Exception {
        useTopic(Ordering.SINGULAR);
        push(300, "busy");
        claim(FAST);
        push(301, "busy");
        becomeSlow(1_000);

        assertThat(cursor.startPoll()).isEqualTo(300L);
        TestDb.update(ds, "DELETE FROM varde.run_queue WHERE task_id = 300");
        assertThat(claim(SLOW)).containsExactly(301L);
    }

    @Test
    void nothingIsLeftOutThatMayStillCommit() throws Exception {
        useTopic(Ordering.SINGULAR);
        becomeSlow(1_000);
        push(2_000, "a");
        claim(SLOW);
        lookAtAll(SLOW);

        assertThat(cursor.startPoll()).as("2,000 was claimed less than a second before the claims that looked at all").isEqualTo(1_000L);
        lookAtAll(SLOW);
        lookAtAll(SLOW);
        assertThat(cursor.startPoll()).isEqualTo(2_000L);
    }

    @Test
    void oneSlowClaimChangesNothing() throws Exception {
        useTopic(Ordering.SINGULAR);
        claim(SLOW);
        claim(SLOW);
        claim(FAST);
        claim(SLOW);
        push(1, "a");

        assertThat(cursor.startPoll()).isEqualTo(KeyedCursor.ALL);
        assertThat(claim(SLOW)).containsExactly(1L);
    }

    @Test
    void whileClaimsAreFastTheyLookAtAll() throws Exception {
        useTopic(Ordering.SINGULAR);
        push(1, "a");
        claim(FAST);
        assertThat(passed).isFalse();
        assertThat(cursor.startPoll()).isEqualTo(KeyedCursor.ALL);
        assertThat(cursor.nanosUntilAll()).as("no claim has to wait for its turn to do so").isZero();
    }

    @Test
    void twentyMillisecondsAreSlow() throws Exception {
        useTopic(Ordering.SINGULAR);
        Duration limit = Duration.ofMillis(20);
        becomeSlow(1_000, limit);
        claim(limit);
        assertThat(passed).as("also after a look at all that took as long").isTrue();
    }

    @Test
    void claimsLookAtAllAgainWhenThatIsFast() throws Exception {
        useTopic(Ordering.SINGULAR);
        becomeSlow(1_000);
        lookAtAll(FAST);
        push(500, "a");

        assertThat(claim(FAST)).containsExactly(500L);
    }

    @Test
    void aPollThatFindsAnOldTaskMakesTheNextClaimLookAtAll() throws Exception {
        useTopic(Ordering.SINGULAR);
        becomeSlow(1_000);
        push(500, "a");
        nanos.addAndGet(cursor.nanosUntilAll());

        long after = cursor.startPoll();
        assertThat(after).isEqualTo(KeyedCursor.ALL);
        cursor.polled(after, true);
        assertThat(claim(SLOW)).containsExactly(500L);
    }

    @Test
    void aPollThatFindsNothingPutsOffTheNextLookAtAll() throws Exception {
        useTopic(Ordering.SINGULAR);
        becomeSlow(1_000);
        nanos.addAndGet(cursor.nanosUntilAll());
        long after = cursor.startPoll();
        nanos.addAndGet(Duration.ofMillis(500).toNanos());
        cursor.polled(after, false);
        assertThat(cursor.nanosUntilAll()).as("ten times as long as the poll took").isEqualTo(Duration.ofSeconds(5).toNanos());
    }

    @Test
    void aClaimThatFailsLetsAnotherOneLookAtAllLater() throws Exception {
        useTopic(Ordering.SINGULAR);
        becomeSlow(1_000);
        push(500, "a");
        nanos.addAndGet(cursor.nanosUntilAll());
        cursor.next(nextClaim(10)); // looks at all, but never comes back

        assertThat(claim(SLOW)).isEmpty();
        nanos.addAndGet(cursor.nanosUntilAll());
        assertThat(claim(SLOW)).containsExactly(500L);
    }

    /** Claims become slow, after a task with this id has been claimed and all have been looked at twice. */
    private void becomeSlow(long newest) throws Exception {
        becomeSlow(newest, SLOW);
    }

    private void becomeSlow(long newest, Duration took) throws Exception {
        push(newest, "newest");
        claim(FAST);
        for (int i = 0; i < 3; i++) {
            nanos.addAndGet(Duration.ofSeconds(1).toNanos());
            claim(took);
        }
        lookAtAll(took);
    }

    private void lookAtAll(Duration took) throws Exception {
        nanos.addAndGet(cursor.nanosUntilAll());
        assertThat(cursor.nanosUntilAll()).isZero();
        claim(took);
    }

    private List<Long> claim(Duration took) throws Exception {
        return claim(took, 10);
    }

    /** Claims as a node does, but pretends that Postgres took this long to find the tasks. */
    private List<Long> claim(Duration took, int limit) throws Exception {
        Claim claim = cursor.next(nextClaim(limit));
        try (Connection conn = ds.getConnection()) {
            Committed got = engine.tasks.commit(conn, List.of(), claim, true);
            passed = cursor.claimed(claim, new Committed(got.settled(), got.claimed(), got.cursor(), got.wrapped(), took.toNanos(), got.oldest()));
            return got.claimed().stream().map(ClaimedRow::taskId).toList();
        }
    }

    private Claim nextClaim(int limit) {
        return new Claim(topic, ordering, false, node, limit, "");
    }

    private void useTopic(Ordering ordering) throws Exception {
        this.ordering = ordering.code();
        try (Connection conn = ds.getConnection()) {
            topic = engine.topicStore.ensure(conn, ordering.name(), TopicOptions.builder().ordering(ordering).build()).id();
        }
    }

    private void push(long id, String key) throws Exception {
        TestDb.update(ds, "INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, lane_key, payload) VALUES ("
            + id + ", " + topic + ", now(), now(), '" + key + "', '" + key + "', '\\x00')");
    }
}
