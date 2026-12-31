package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** What one claim takes from a queue that is set up row by row, and where the next one goes on. */
class ClaimStatementsTest {

    private static final int VISIT = 100;
    private static HikariDataSource ds;
    private static VardeEngine engine;
    private static int topics;

    private Connection conn;
    private long node;

    /** The keys of the claimed tasks in alphabetical order, the last key it visited, and whether there is nothing after that. */
    private record Claimed(List<String> keys, List<Long> tasks, @Nullable String cursor, boolean ended) {}

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(4);
        engine = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).build();
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    @BeforeEach
    void connect() throws SQLException {
        conn = ds.getConnection();
        // A claim never waits for another transaction
        execute(conn, "SET lock_timeout = '3s'");
        node = engine.db.sql(Sql.load("node/register")).set("name", "n").set("topics", null).set("lease_ms", 600_000L)
            .list(conn, rs -> rs.getLong(1)).getFirst();
    }

    @AfterEach
    void disconnect() throws SQLException {
        if (!conn.getAutoCommit()) {
            conn.rollback();
            conn.setAutoCommit(true);
        }
        execute(conn, "RESET lock_timeout");
        conn.close();
    }

    private static void execute(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private int topic(TopicOptions.Builder options) throws SQLException {
        return engine.topicStore.ensure(conn, "claims-" + topics++, options.build());
    }

    private int topic(Ordering ordering) throws SQLException {
        return topic(TopicOptions.builder().ordering(ordering));
    }

    private int capped(int perKey) throws SQLException {
        return topic(TopicOptions.builder().ordering(Ordering.FAIR).maxConcurrencyPerKey(perKey));
    }

    /** Adds a ready task for each key, in this order. */
    private List<Long> ready(int topic, String... keys) throws SQLException {
        return ready(topic, 0, keys);
    }

    private List<Long> ready(int topic, int priority, String... keys) throws SQLException {
        List<Long> tasks = new ArrayList<>();
        for (String key : keys) {
            long task = TestDb.query(ds, "SELECT nextval('varde.task_id_seq')");
            tasks.add(task);
            execute(conn, "INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, lane_key, priority) VALUES ("
                + task + ", " + topic + ", now(), now(), '" + key + "', '" + key + "', " + priority + ")");
        }
        return tasks;
    }

    /** Makes a task one that runs, or waits for its retry, in this slot of its key. */
    private void holds(long task, int stage, long slot) throws SQLException {
        execute(conn, "UPDATE varde.run_queue SET stage = " + stage + ", lane_slot = " + slot + ", claims = 1, node_id = "
            + (stage == 1 ? node : "NULL") + " WHERE task_id = " + task);
    }

    private void running(int topic, String key, long slot) throws SQLException {
        long task = ready(topic, key).getFirst();
        holds(task, 1, slot == 0 ? 0 : slot < 0 ? -task : slot);
    }

    private Claimed claim(Connection conn, int topic, Ordering ordering, int limit, int visit, String cursor) throws SQLException {
        List<String> keys = new ArrayList<>();
        List<Long> tasks = new ArrayList<>();
        return engine.db.sql(ordering == Ordering.SINGULAR ? ClaimStore.CLAIM_SINGULAR : ClaimStore.CLAIM_FAIR).set("topic", topic)
            .set("node", node).set("limit", limit).set("visit", visit).set("cursor", cursor).list(conn, rs -> {
                if (rs.getString("identifier") != null) {
                    keys.add(rs.getString("identifier"));
                    tasks.add(rs.getLong("task_id"));
                }
                return new Claimed(keys.stream().sorted().toList(), tasks.stream().sorted().toList(), rs.getString("cursor"),
                    rs.getBoolean("ended"));
            }).getLast();
    }

    private Claimed claim(int topic, Ordering ordering, int limit) throws SQLException {
        return claim(conn, topic, ordering, limit, VISIT, "");
    }

    // ---- which key ----

    @ParameterizedTest
    @EnumSource(names = { "SINGULAR", "FAIR" })
    void keysTakeTurns(Ordering ordering) throws SQLException {
        int topic = topic(ordering);
        ready(topic, "c", "a", "b", "a");
        String cursor = "";
        for (String key : List.of("a", "b", "c")) {
            Claimed claimed = claim(conn, topic, ordering, 1, VISIT, cursor);
            assertThat(claimed.keys).containsExactly(key);
            assertThat(claimed.cursor).as("it goes on right after the key that it took").isEqualTo(key);
            assertThat(claimed.ended).isFalse();
            cursor = key;
        }
        Claimed after = claim(conn, topic, ordering, 1, VISIT, cursor);
        assertThat(after.keys).isEmpty();
        assertThat(after.ended).isTrue();
    }

    @ParameterizedTest
    @EnumSource(names = { "SINGULAR", "FAIR" })
    void anUrgentTaskGoesBeforeTheTurnsOfOtherKeys(Ordering ordering) throws SQLException {
        int topic = topic(ordering);
        ready(topic, "a", "z");
        List<Long> urgent = ready(topic, 1, "z", "y");
        assertThat(claim(topic, ordering, 1).tasks).containsExactly(urgent.getFirst());
        assertThat(claim(topic, ordering, 1).tasks).containsExactly(urgent.getLast());
        assertThat(claim(topic, ordering, 1).keys).containsExactly("a");
    }

    @Test
    void theMostUrgentTaskIsTheOldestOfThoseWithTheHighestPriority() throws SQLException {
        for (Ordering ordering : List.of(Ordering.SINGULAR, Ordering.FAIR)) {
            int topic = topic(ordering);
            List<Long> urgent = ready(topic, 5, "z", "y", "x", "w", "v", "u");
            assertThat(claim(topic, ordering, 1).tasks).containsExactly(urgent.getFirst());
            int one = topic(ordering);
            ready(one, 5, "k");
            List<Long> more = ready(one, 9, "k");
            assertThat(claim(one, ordering, 1).tasks).isEqualTo(more);
            int several = topic(ordering);
            ready(several, 1, "a", "b", "c", "d", "e");
            List<Long> most = ready(several, 9, "z");
            assertThat(claim(several, ordering, 1).tasks).isEqualTo(most);
            int two = topic(ordering);
            ready(two, 1, "a");
            List<Long> second = ready(two, 9, "b");
            assertThat(claim(two, ordering, 1).tasks).isEqualTo(second);
        }
    }

    /** A node may still have the ordering from before a deploy. The heartbeat tells it the new one. */
    @Test
    void aTopicThatIsPausedOrHasAnotherOrderingHasNothingToClaim() throws SQLException {
        int fair = topic(Ordering.FAIR);
        ready(fair, "a");
        assertThat(claim(fair, Ordering.SINGULAR, 5)).isEqualTo(new Claimed(List.of(), List.of(), null, true));
        int singular = topic(Ordering.SINGULAR);
        ready(singular, "a");
        assertThat(claim(singular, Ordering.FAIR, 5)).isEqualTo(new Claimed(List.of(), List.of(), null, true));
        execute(conn, "UPDATE varde.topic SET paused_at = now() WHERE id = " + singular);
        assertThat(claim(singular, Ordering.SINGULAR, 5)).isEqualTo(new Claimed(List.of(), List.of(), null, true));
        execute(conn, "UPDATE varde.topic SET paused_at = NULL WHERE id = " + singular);
        assertThat(claim(singular, Ordering.SINGULAR, 5).keys).containsExactly("a");
    }

    /** Or else a claim that finds nothing would read the whole queue. */
    @ParameterizedTest
    @EnumSource(names = { "SINGULAR", "FAIR" })
    void aClaimLooksAtSoManyKeysAndLeavesTheRestToTheNext(Ordering ordering) throws SQLException {
        int topic = ordering == Ordering.FAIR ? capped(1) : topic(ordering);
        for (String key : List.of("a", "b", "c")) {
            running(topic, key, ordering == Ordering.FAIR ? 1 : 0);
        }
        ready(topic, "a", "b", "c", "d");
        Claimed three = claim(conn, topic, ordering, 1, 3, "");
        assertThat(three.keys).isEmpty();
        assertThat(three.cursor).isEqualTo("c");
        assertThat(three.ended).isFalse();
        Claimed four = claim(conn, topic, ordering, 2, 4, "");
        assertThat(four.keys).containsExactly("d");
        assertThat(four.ended).as("there may be more after the last one it looked at").isFalse();
        Claimed five = claim(conn, topic, ordering, 2, 5, "");
        assertThat(five.keys).isEmpty();
        assertThat(five.ended).isTrue();
    }

    // ---- claims that leave out older tasks, see KeyedCursor ----

    private TaskStore.Committed claimAfter(int topic, Ordering ordering, int limit, long after, @Nullable Long oldestAfter)
            throws SQLException {
        TaskStore.Claim claim = new TaskStore.Claim(topic, Codes.of(ordering), false, node, limit, "").from("", after, oldestAfter);
        return engine.tasks.commit(conn, List.of(), claim, true);
    }

    @ParameterizedTest
    @EnumSource(names = { "SINGULAR", "FAIR" })
    void leavesOutATaskAndThoseBeforeIt(Ordering ordering) throws SQLException {
        int topic = topic(ordering);
        List<Long> urgent = ready(topic, 5, "a", "b", "c");
        List<Long> tasks = ready(topic, "d", "e", "f");
        assertThat(claimAfter(topic, ordering, 10, tasks.get(1), null).claimed()).extracting(ClaimedRow::taskId)
            .containsExactly(tasks.get(2));
        assertThat(claimAfter(topic, ordering, 10, urgent.get(1), null).claimed()).extracting(ClaimedRow::taskId)
            .containsExactly(urgent.get(2), tasks.get(0), tasks.get(1));
        assertThat(claimAfter(topic, ordering, 10, 0, null).claimed()).extracting(ClaimedRow::taskId)
            .containsExactly(urgent.get(0), urgent.get(1));
    }

    /** It finds a key by its new tasks, and then takes the first one that is ready, however old. */
    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void aKeyKeepsItsOrderWhateverIsLeftOut(int priority) throws SQLException {
        ready(topic(Ordering.SINGULAR), 9, "k");
        int topic = topic(Ordering.SINGULAR);
        long suspended = ready(topic, 9, "k").getFirst();
        holds(suspended, 3, -suspended);
        List<Long> tasks = ready(topic, 1, "k", "k");
        tasks.addFirst(ready(topic, 2, "k").getFirst());
        ready(topic, 9, "left out");
        long newest = ready(topic, priority, "k").getFirst();
        for (long task : tasks) {
            assertThat(claimAfter(topic, Ordering.SINGULAR, 10, newest - 1, null).claimed()).extracting(ClaimedRow::taskId)
                .containsExactly(task);
            execute(conn, "DELETE FROM varde.run_queue WHERE task_id = " + task);
        }
    }

    @ParameterizedTest
    @EnumSource(names = { "SINGULAR", "FAIR" })
    void aClaimThatLooksAtAllFindsTheOldestThatIsLeft(Ordering ordering) throws SQLException {
        ready(topic(ordering), "elsewhere");
        int topic = topic(ordering);
        List<Long> tasks = ready(topic, "a", "b", "c", "d");
        assertThat(claimAfter(topic, ordering, 2, KeyedCursor.ALL, 0L).oldest()).as("it has just taken a and b").isEqualTo(tasks.get(2));
        assertThat(claimAfter(topic, ordering, 0, KeyedCursor.ALL, tasks.get(2)).oldest()).isEqualTo(tasks.get(3));
        assertThat(claimAfter(topic, ordering, 0, KeyedCursor.ALL, tasks.get(3)).oldest()).isNull();
    }

    /** By a clock that is always this much later than the start of the statement. */
    @ParameterizedTest
    @EnumSource(names = { "SINGULAR", "FAIR" })
    void aClaimSaysHowLongItTook(Ordering ordering) throws SQLException {
        int topic = topic(ordering);
        execute(conn, "CREATE SCHEMA IF NOT EXISTS slow");
        execute(conn, "CREATE OR REPLACE FUNCTION slow.clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE AS "
            + "$$ SELECT pg_catalog.statement_timestamp() + interval '1.5 seconds' $$");
        execute(conn, "SET search_path = slow, pg_catalog");
        try {
            assertThat(claimAfter(topic, ordering, 1, KeyedCursor.ALL, null).tookNanos()).isEqualTo(1_500_000_000L);
            assertThat(claimAfter(topic, ordering, 1, KeyedCursor.ALL, 0L).tookNanos()).as("the look for the oldest counts too")
                .isEqualTo(3_000_000_000L);
        } finally {
            execute(conn, "RESET search_path");
        }
    }

    // ---- other transactions ----

    @ParameterizedTest
    @EnumSource(names = { "SINGULAR", "FAIR" })
    void aClaimPassesATaskThatSomeoneElseHasLocked(Ordering ordering) throws SQLException {
        int topic = topic(ordering);
        List<Long> tasks = ready(topic, "a", "a", "b");
        try (Connection admin = ds.getConnection()) {
            admin.setAutoCommit(false);
            execute(admin, "SELECT 1 FROM varde.run_queue WHERE task_id = " + tasks.getFirst() + " FOR UPDATE");
            assertThat(claim(topic, ordering, 5).tasks).as("SINGULAR keeps the order of a key, so it leaves all of it")
                .isEqualTo(ordering == Ordering.FAIR ? tasks.subList(1, 3) : tasks.subList(2, 3));
            admin.rollback();
            admin.setAutoCommit(true);
        }
    }

    @Test
    void aFifoClaimPassesATaskThatSomeoneElseHasLocked() throws SQLException {
        int topic = topic(Ordering.FIFO);
        List<Long> tasks = ready(topic, "a", "b");
        execute(conn, "UPDATE varde.run_queue SET lane_key = NULL WHERE topic_id = " + topic);
        try (Connection admin = ds.getConnection()) {
            admin.setAutoCommit(false);
            execute(admin, "SELECT 1 FROM varde.run_queue WHERE task_id = " + tasks.getFirst() + " FOR UPDATE");
            assertThat(engine.db.sql(ClaimStore.CLAIM_FIFO).set("topic", topic).set("node", node).set("limit", 5)
                .set("cursor", Long.toString(Long.MIN_VALUE)).list(conn, rs -> rs.getLong("task_id"))).containsExactly(tasks.getLast());
            admin.rollback();
            admin.setAutoCommit(true);
        }
    }

    /**
     * Stops a claim between its look at the queue and the lock on the task it found. Another claim takes the task meanwhile.
     */
    @ParameterizedTest
    @EnumSource(names = { "SINGULAR", "FAIR" })
    void aTaskThatAnotherClaimTookJustNowIsLeftAlone(Ordering ordering) throws Exception {
        int topic = ordering == Ordering.FAIR ? capped(2) : topic(ordering);
        long task = ready(topic, "k").getFirst();
        execute(conn, "CREATE SCHEMA IF NOT EXISTS slow");
        execute(conn, """
            CREATE OR REPLACE FUNCTION slow.pg_try_advisory_xact_lock(int, int) RETURNS boolean LANGUAGE sql VOLATILE AS
            'SELECT pg_advisory_xact_lock_shared(4711); SELECT pg_catalog.pg_try_advisory_xact_lock($1, $2)'""");
        try (Connection other = ds.getConnection(); Connection slow = ds.getConnection();
             ExecutorService thread = Executors.newSingleThreadExecutor()) {
            execute(slow, "SET search_path = slow, pg_catalog");
            other.setAutoCommit(false);
            execute(other, "SELECT pg_advisory_xact_lock(4711)");
            Future<Claimed> claim = thread.submit(() -> claim(slow, topic, ordering, 5, VISIT, ""));
            TestDb.awaitLockWait(ds);
            assertThat(claim(topic, ordering, 5).tasks).containsExactly(task);
            other.commit();
            other.setAutoCommit(true);
            assertThat(claim.get(10, TimeUnit.SECONDS).tasks).isEmpty();
            execute(slow, "RESET search_path");
        }
        assertThat(TestDb.query(ds, "SELECT claims FROM varde.run_queue WHERE task_id = " + task)).isEqualTo(1);
    }

    @Test
    void claimsShareAKeyThatHasNoLimit() throws SQLException {
        int topic = topic(Ordering.FAIR);
        List<Long> tasks = ready(topic, "a", "a", "a", "a");
        try (Connection other = ds.getConnection()) {
            other.setAutoCommit(false);
            assertThat(claim(other, topic, Ordering.FAIR, 2, VISIT, "").tasks).isEqualTo(tasks.subList(0, 2));
            assertThat(claim(topic, Ordering.FAIR, 2).tasks).isEqualTo(tasks.subList(2, 4));
            other.commit();
            other.setAutoCommit(true);
        }
    }

    @Test
    void aClaimLeavesAKeyWithALimitToTheClaimThatIsBusyWithIt() throws SQLException {
        int topic = capped(2);
        ready(topic, "a", "a", "a", "b");
        try (Connection other = ds.getConnection()) {
            other.setAutoCommit(false);
            assertThat(claim(other, topic, Ordering.FAIR, 1, VISIT, "").keys).containsExactly("a");
            Claimed meanwhile = claim(topic, Ordering.FAIR, 5);
            assertThat(meanwhile.keys).containsExactly("b");
            assertThat(meanwhile.ended).as("the key that it left alone may have more").isFalse();
            other.commit();
            other.setAutoCommit(true);
        }
        assertThat(claim(topic, Ordering.FAIR, 5).keys).as("one runs already").containsExactly("a");
    }

    // ---- FAIR ----

    @Test
    void theKeysWithTheFewestRunningTasksCatchUpFirst() throws SQLException {
        int topic = topic(Ordering.FAIR);
        for (String key : List.of("a", "a", "a", "a", "a", "b")) {
            running(topic, key, -1);
        }
        ready(topic, "a", "a", "a", "b", "b", "b", "c", "c", "c");
        assertThat(claim(topic, Ordering.FAIR, 3).keys).as("then b and c run 2 tasks each").containsExactly("b", "c", "c");
        assertThat(claim(topic, Ordering.FAIR, 2).keys).containsExactly("b", "c");
    }

    /** The unique index on the slots guards the limit, so a task without one of the slots 1 to N would get past it. */
    @Test
    void aTaskTakesAFreeSlotOfItsKeyInItsOwnTopic() throws SQLException {
        int elsewhere = capped(3);
        running(elsewhere, "k", 1);
        running(elsewhere, "k", 3);
        int topic = capped(3);
        running(topic, "k", 2);
        ready(topic, "k", "k", "k");
        List<Long> tasks = claim(topic, Ordering.FAIR, 5).tasks;
        Map<Long, Long> slots = new TreeMap<>();
        for (long task : tasks) {
            slots.put(TestDb.query(ds, "SELECT lane_slot FROM varde.run_queue WHERE task_id = " + task), task);
        }
        assertThat(slots).containsOnlyKeys(1L, 3L);
    }

    @Test
    void aClaimSaysWhetherAKeyMayHaveMore() throws SQLException {
        int full = capped(2);
        ready(full, "a", "a", "a", "b");
        Claimed three = claim(full, Ordering.FAIR, 4);
        assertThat(three.keys).containsExactly("a", "a", "b");
        assertThat(three.ended).as("a has reached its limit, and b has no more").isTrue();

        int busy = capped(3);
        ready(busy, "a", "a", "a", "b");
        Claimed again = claim(busy, Ordering.FAIR, 4);
        assertThat(again.keys).containsExactly("a", "a", "b");
        assertThat(again.ended).as("a got its share, but may run one more").isFalse();

        int uneven = capped(4);
        running(uneven, "b", 1);
        ready(uneven, "a", "a", "a", "a", "b");
        Claimed most = claim(uneven, Ordering.FAIR, 5);
        assertThat(most.keys).containsExactly("a", "a", "a", "b");
        assertThat(most.ended).as("a got its share of 3, but may run one more").isFalse();

        int last = capped(3);
        ready(last, "a");
        assertThat(claim(last, Ordering.FAIR, 5).ended).as("it was the only one").isTrue();

        int behind = capped(10);
        for (int slot = 1; slot <= 5; slot++) {
            running(behind, "a", slot);
        }
        ready(behind, "a", "b");
        Claimed first = claim(behind, Ordering.FAIR, 3);
        assertThat(first.keys).containsExactly("b");
        assertThat(first.ended).as("a got no share, but has a task").isFalse();
    }

    // ---- SINGULAR ----

    @Test
    void aRetryThatIsBehindInLineBlocksNothing() throws SQLException {
        int topic = topic(TopicOptions.builder().ordering(Ordering.SINGULAR).laneBlocking(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED));
        long retry = ready(topic, "k").getFirst();
        holds(retry, 2, -retry);
        long urgent = ready(topic, 5, "k").getFirst();
        long later = ready(topic, "k").getFirst();
        TaskStore.Claim claim = new TaskStore.Claim(topic, 1, true, node, 5, "");
        assertThat(engine.tasks.commit(conn, List.of(), claim, true).claimed()).extracting(ClaimedRow::taskId).containsExactly(urgent);
        execute(conn, "DELETE FROM varde.run_queue WHERE task_id = " + urgent);
        assertThat(engine.tasks.commit(conn, List.of(), claim, true).claimed()).as("the retry comes before task %d", later).isEmpty();
    }

    /** An older task can come back while a newer one waits for its retry, such as when it is resumed. */
    @Test
    void anOlderTaskDoesNotWaitForTheRetryOfANewerOne() throws SQLException {
        int topic = topic(Ordering.SINGULAR);
        List<Long> tasks = ready(topic, "k", "k");
        holds(tasks.get(1), 2, -tasks.get(1));
        assertThat(claim(topic, Ordering.SINGULAR, 5).tasks).containsExactly(tasks.getFirst());
    }

    @Test
    void aDeadLetterBlocksItsKeyWhateverElseFailed() throws SQLException {
        int topic = topic(TopicOptions.builder().ordering(Ordering.SINGULAR).laneBlocking(LaneBlocking.ON_DEAD_LETTER));
        ready(topic, "j", "k", "l");
        for (String key : List.of("i", "k", "z")) {
            execute(conn, "INSERT INTO varde.task_outcome (task_id, topic_id, created_at, completed_at, claims, failures, outcome, identifier)"
                + " VALUES (nextval('varde.task_id_seq'), " + topic + ", now(), now(), 1, 1, 6, '" + key + "')");
        }
        assertThat(claim(topic, Ordering.SINGULAR, 5).keys).containsExactly("j", "l");
    }

    // ---- around the claims ----

    /** Such a task is only deleted when it succeeds. See task/complete.sql. */
    @Test
    void aTaskThatStillCountsForSomethingIsNotJustDeleted() throws SQLException {
        int topic = topic(TopicOptions.builder().ordering(Ordering.FIFO).retention(Retention.none()));
        List<Long> tasks = ready(topic, "plain", "dedup", "batch");
        execute(conn, "UPDATE varde.run_queue SET lane_key = NULL WHERE topic_id = " + topic);
        execute(conn, "UPDATE varde.run_queue SET dedup_key = 'd', dedup_until = now() + interval '1 hour' WHERE task_id = " + tasks.get(1));
        execute(conn, "UPDATE varde.run_queue SET batch_id = 1 WHERE task_id = " + tasks.get(2));
        TaskStore.Claim claim = new TaskStore.Claim(topic, 0, false, node, 5, Long.toString(Long.MIN_VALUE));
        assertThat(engine.tasks.commit(conn, List.of(), claim, true).claimed()).filteredOn(ClaimedRow::lean)
            .extracting(ClaimedRow::identifier).containsExactly("plain");
    }

    /** The connection goes back to the application's pool. */
    @Test
    void aClaimLeavesNoSettingsBehind() throws SQLException {
        int topic = topic(Ordering.SINGULAR);
        ready(topic, "k");
        conn.setAutoCommit(false);
        engine.db.planSettings().list(conn, _ -> 1);
        List<String> settings = new ArrayList<>(List.of("plan_cache_mode", "enable_seqscan", "enable_bitmapscan", "enable_hashjoin",
            "enable_mergejoin"));
        if (TestDb.query(ds, "SELECT count(*) FROM pg_settings WHERE name = 'jit' AND reset_val = 'on'") == 1) { // not from Postgres 19 on
            settings.add("jit");
        }
        assertThat(changed()).containsExactlyInAnyOrderElementsOf(settings);
        assertThat(claim(topic, Ordering.SINGULAR, 1).tasks).hasSize(1);
        conn.commit();
        assertThat(changed()).isEmpty();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT current_setting('varde.claimed', true)")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isNullOrEmpty();
        }
        conn.commit();
    }

    /** The planner's settings that are not as they were when the connection was opened. */
    private List<String> changed() throws SQLException {
        List<String> names = new ArrayList<>();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT name FROM pg_settings WHERE setting <> reset_val "
                + "AND (name LIKE 'enable%' OR name IN ('jit', 'plan_cache_mode'))")) {
            while (rs.next()) {
                names.add(rs.getString(1));
            }
        }
        return names;
    }

    /** It asks for the same tasks as claim/fifo.sql: those after the cursor, and those with a higher priority than its. */
    @Test
    void anIdleTopicIsReadyWhenAClaimFromItsCursorOnFindsATask() throws SQLException {
        int topic = topic(Ordering.FIFO);
        List<Long> tasks = ready(topic, 2, "first", "second", "third");
        execute(conn, "UPDATE varde.run_queue SET lane_key = NULL WHERE topic_id = " + topic);
        long urgent = 2L << 47;
        assertThat(isReady(topic, tasks.get(0) - urgent)).isTrue();
        assertThat(isReady(topic, tasks.get(1) - urgent)).isTrue();
        assertThat(isReady(topic, tasks.get(2) - urgent)).as("all have been passed").isFalse();
        long normal = tasks.get(2) + 1;
        assertThat(isReady(topic, normal)).as("it has a higher priority").isTrue();
        assertThat(isReady(topic, normal - (1L << 47))).isTrue();
        assertThat(isReady(topic, normal - (3L << 47))).as("it comes after the cursor").isTrue();
        execute(conn, "UPDATE varde.run_queue SET node_id = " + node + " WHERE topic_id = " + topic);
        assertThat(isReady(topic, normal)).as("they run").isFalse();
        execute(conn, "UPDATE varde.run_queue SET node_id = NULL WHERE task_id = " + tasks.get(1));
        assertThat(isReady(topic, normal)).as("one is enough").isTrue();
        assertThat(isReady(topic, tasks.get(0) - urgent)).isTrue();
    }

    private boolean isReady(int topic, long cursor) throws SQLException {
        boolean ready = !engine.db.sql(Sql.load("claim/ready_topics")).set("topics", List.of(topic)).set("cursors", List.of(cursor))
            .list(conn, rs -> rs.getInt(1)).isEmpty();
        conn.setAutoCommit(false);
        boolean claims = !engine.db.sql(ClaimStore.CLAIM_FIFO).set("topic", topic).set("node", node).set("limit", 1)
            .set("cursor", Long.toString(cursor)).list(conn, rs -> rs.getLong("task_id")).isEmpty();
        conn.rollback();
        conn.setAutoCommit(true);
        assertThat(ready).isEqualTo(claims);
        return ready;
    }
}
