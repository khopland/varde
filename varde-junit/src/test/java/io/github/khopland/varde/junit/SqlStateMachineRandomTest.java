package io.github.khopland.varde.junit;

import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.AdminTarget;
import io.github.khopland.varde.engine.PostgresProtocol;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/**
 * Seeded random-sequence test of the Java + plain-SQL state machine against a small in-memory reference model.
 *
 * <p>Each step runs one operation (push in every insertion mode, claim, complete, fail, later, filter,
 * cancel, cancel-pending, revive, discard, run-now, reschedule, reprioritize, replay, the bulk
 * {@code VardeAdmin.Selector} variants of the admin actions, housekeeping, node loss, pause/resume, and fenced
 * probes with stale claim tokens) against embedded Postgres, then compares every row of {@code run_queue},
 * {@code dead_letter}, {@code task_outcome}, and node liveness with the model.
 *
 * <p>FIFO claims are predicted exactly. SINGULAR and FAIR claims depend on the node's shard leases, and FAIR also on
 * its rotating key cursor, so the model checks the rules any correct one obeys (see {@code checkSingularClaim} and
 * {@code checkFairClaim}) and then applies it;
 * every row's {@code lane_shard} and {@code fairness_key} is still compared exactly, which covers each path that
 * requeues or re-inserts a task.
 */
class SqlStateMachineRandomTest {

    private static final long MINUTE = 60_000L;
    private static final long LEASE_MS = 365L * 24 * 60 * MINUTE;
    private static final List<String> IDENTS = List.of("k1", "k2", "k3");
    private static final List<String> DEDUPS = List.of("d1", "d2");

    private record TopicConf(
        String name,
        Ordering ordering,
        LaneBlocking laneBlocking,
        boolean replaceable,
        long initialMs,
        double multiplier,
        long maxMs,
        int attempts,
        @Nullable Long budgetMs,
        @Nullable Integer maxPerKey,
        int succeededRetentionDays
    ) {
        TopicConf(String name, Ordering ordering, LaneBlocking laneBlocking, boolean replaceable, long initialMs,
                  double multiplier, long maxMs, int attempts, @Nullable Long budgetMs) {
            this(name, ordering, laneBlocking, replaceable, initialMs, multiplier, maxMs, attempts, budgetMs, null, 7);
        }

        TopicConf(String name, Ordering ordering, LaneBlocking laneBlocking, boolean replaceable, long initialMs,
                  double multiplier, long maxMs, int attempts, @Nullable Long budgetMs, int succeededRetentionDays) {
            this(name, ordering, laneBlocking, replaceable, initialMs, multiplier, maxMs, attempts, budgetMs, null, succeededRetentionDays);
        }

        boolean fair() {
            return ordering == Ordering.FAIR;
        }

        /** Claimed on leased shards, by a statement that commits by itself. */
        boolean sharded() {
            return ordering != Ordering.FIFO;
        }

        TopicOptions toOptions() {
            RetryPolicy rp = new RetryPolicy(
                Duration.ofMillis(initialMs),
                multiplier,
                Duration.ofMillis(maxMs),
                0.0,
                attempts,
                budgetMs != null ? Duration.ofMillis(budgetMs) : null
            );
            return TopicOptions.builder()
                .ordering(ordering)
                .laneBlocking(laneBlocking)
                .maxConcurrencyPerKey(maxPerKey)
                .retryPolicy(rp)
                .succeededRetentionDays(succeededRetentionDays)
                .replaceable(replaceable)
                .settingsVersion(0)
                .build();
        }
    }

    private static final List<TopicConf> TOPICS = List.of(
        new TopicConf("rnd-fifo", Ordering.FIFO, LaneBlocking.NONE, false, MINUTE, 2.0, 4 * MINUTE, 5, 2 * MINUTE, 0),
        new TopicConf("rnd-budget", Ordering.FIFO, LaneBlocking.NONE, true, MINUTE, 2.0, 4 * MINUTE, 6, MINUTE, 7),
        new TopicConf("rnd-sing-a", Ordering.SINGULAR, LaneBlocking.ON_DEAD_LETTER, true, MINUTE, 2.0, 4 * MINUTE, 3, null, 7),
        new TopicConf("rnd-sing-b", Ordering.SINGULAR, LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED, true, MINUTE, 2.0, 4 * MINUTE, 2, null, 7),
        new TopicConf("rnd-sing", Ordering.SINGULAR, LaneBlocking.NONE, false, 2 * MINUTE, 1.0, 2 * MINUTE, 2, null, 0),
        new TopicConf("rnd-fair", Ordering.FAIR, LaneBlocking.NONE, true, MINUTE, 2.0, 4 * MINUTE, 3, null, 1, 7),
        new TopicConf("rnd-fair-open", Ordering.FAIR, LaneBlocking.NONE, false, MINUTE, 1.0, MINUTE, 2, 2 * MINUTE, null, 0)
    );

    /** The fairness key a push may name in place of its identifier; it puts several identifiers in one line. */
    private static final String SHARED_KEY = "g";

    /** Paths every CI run must reach, so a change to the generator cannot quietly stop testing them. */
    private static final List<String> REQUIRED_COVERAGE = List.of(
        "push.append", "push.coalesce-merge", "push.dedup-hit", "push.delayed",
        "push.replace", "push.replace-dead", "push.replace-waiting",
        "claim.task", "claim.paused", "claim.dead-node",
        "claim.singular-blocked", "claim.lane-blocked-dead", "claim.lane-blocked-suspended",
        "fence.refused", "complete", "fail.retry", "fail.dead", "fail.budget", "fail.cancel-honoured",
        "later", "suspend", "resume-suspended", "filter", "cancel.active", "cancel.queued", "cancel.request", "cancel.pending",
        "revive", "discard", "run-now", "replay",
        "reschedule.scheduled", "reschedule.ready", "reprioritize", "reprioritize.singular-skipped",
        "bulk.cancel", "bulk.cancel-request", "bulk.run-now", "bulk.revive", "bulk.discard",
        "housekeep.promoted", "housekeep.expired", "housekeep.requeued", "housekeep.node-stopped",
        "unregister.requeued", "complete-and-claim.ok", "complete-and-claim.rolled-back",
        "push.fairness-key", "claim.fair", "claim.fair-at-limit", "claim.fair-same-key", "claim.singular", "claim.singular-empty",
        "complete-and-claim.fused", "complete-and-claim.fused-lean", "complete-and-claim.transactional");

    private static final Map<String, Integer> COVERAGE = new TreeMap<>();

    @TestFactory
    Stream<DynamicTest> randomOperationSequencesMatchTheReferenceModel() {
        int steps = Integer.getInteger("varde.random.steps", 300);
        boolean defaultSeeds = System.getProperty("varde.random.seeds") == null;
        synchronized (COVERAGE) {
            COVERAGE.clear();
        }
        Stream<DynamicTest> runs = seeds().stream()
            .map(seed -> DynamicTest.dynamicTest("seed " + seed, () -> run(seed, steps)));
        Stream<DynamicTest> coverage = Stream.of(DynamicTest.dynamicTest("coverage", () -> {
            synchronized (COVERAGE) {
                System.out.println("SqlStateMachineRandomTest coverage: " + COVERAGE);
                List<String> missed = REQUIRED_COVERAGE.stream().filter(k -> !COVERAGE.containsKey(k)).toList();
                if (defaultSeeds && !missed.isEmpty()) {
                    throw new AssertionError("The default seeds no longer reach: " + missed);
                }
            }
        }));
        return Stream.concat(runs, coverage);
    }

    private static void run(long seed, int steps) throws SQLException {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Connection conn = db.dataSource().getConnection()) {
            Run run = new Run(seed, steps, conn);
            run.execute();
            synchronized (COVERAGE) {
                run.coverage.forEach((k, v) -> COVERAGE.merge(k, v, Integer::sum));
            }
        }
    }

    private static List<Long> seeds() {
        String prop = System.getProperty("varde.random.seeds");
        if (prop == null || prop.isBlank()) {
            return LongStream.rangeClosed(1, 48).boxed().toList();
        }
        if (prop.startsWith("count:")) {
            int n = Integer.parseInt(prop.substring("count:".length()).trim());
            SecureRandom random = new SecureRandom();
            List<Long> out = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                out.add(random.nextLong());
            }
            System.out.println("SqlStateMachineRandomTest seeds: " + out);
            return List.copyOf(out);
        }
        return Arrays.stream(prop.split(",", -1)).map(String::trim).filter(s -> !s.isEmpty()).map(Long::parseLong).toList();
    }

    // -----------------------------------------------------------------------------------------------
    // Reference model
    // -----------------------------------------------------------------------------------------------

    private static final class Row {
        final long id;
        final int topic;
        final String ident;
        int state;
        int claims;
        int failures;
        int priority;
        @Nullable Long node;
        final boolean coalescable;
        final @Nullable String dedup;
        int leaseRequeues;
        boolean cancelRequested;
        long runAt;
        @Nullable Long expiresAt;
        @Nullable Long firstFailedAt;
        /** The fairness key the task's system metadata names, if any. */
        @Nullable String fairnessKey;

        Row(long id, int topic, String ident, boolean coalescable, @Nullable String dedup) {
            this.id = id;
            this.topic = topic;
            this.ident = ident;
            this.coalescable = coalescable;
            this.dedup = dedup;
        }
    }

    private record Dead(long id, int topic, String ident, int claims, int failures, @Nullable String fairnessKey) {}

    private record Outcome(int code, int topic, String ident, @Nullable String fairnessKey) {}

    private static final class NodeState {
        long expiresAt;
        boolean stopped;

        NodeState(long expiresAt) {
            this.expiresAt = expiresAt;
        }
    }

    private static final Comparator<Row> CLAIM_ORDER =
        Comparator.comparingInt((Row r) -> -r.priority).thenComparingLong(r -> r.id);

    @FunctionalInterface
    private interface SqlWork<R> {
        R run(Connection conn) throws SQLException;
    }

    private static final class Run {
        private final long seed;
        private final int steps;
        private final Random rnd;
        private final List<String> history = new ArrayList<>();
        private final int[] topicIds = new int[TOPICS.size()];
        private final boolean[] paused = new boolean[TOPICS.size()];
        private final Map<String, Integer> shardOf = new HashMap<>();
        private final TreeMap<Long, Row> queue = new TreeMap<>();
        private final TreeMap<Long, Dead> dead = new TreeMap<>();
        private final TreeMap<Long, Outcome> outcomes = new TreeMap<>();
        private final TreeMap<Long, NodeState> nodes = new TreeMap<>();
        private final List<Long> workers = new ArrayList<>();
        private final Map<String, Integer> coverage = new TreeMap<>();
        private final Connection conn;
        private Duration currentOffset = Duration.ZERO;
        private final PostgresProtocol protocol = PostgresProtocol.create(() -> currentOffset);
        private Instant baseInstant = Instant.EPOCH;
        private long now;
        private long maxKnownId;
        private int step;

        Run(long seed, int steps, Connection conn) {
            this.seed = seed;
            this.steps = steps;
            this.rnd = new Random(seed);
            this.conn = conn;
        }

        void execute() throws SQLException {
            setUp();
            for (step = 1; step <= steps; step++) {
                randomOperation();
                verify();
            }
        }

        private void setUp() throws SQLException {
            conn.setAutoCommit(true);
            try (PreparedStatement ps = conn.prepareStatement("SELECT date_trunc('second', now())");
                 ResultSet rs = ps.executeQuery()) {
                rs.next();
                baseInstant = rs.getTimestamp(1).toInstant();
            }
            op(c -> {
                for (int i = 0; i < TOPICS.size(); i++) {
                    TopicConf t = TOPICS.get(i);
                    topicIds[i] = protocol.ensureTopic(c, t.name(), t.toOptions());
                }
                for (String ident : Stream.concat(IDENTS.stream(), Stream.of(SHARED_KEY)).toList()) {
                    try (PreparedStatement ps = c.prepareStatement("SELECT hashtext(?) & 63")) {
                        ps.setString(1, ident);
                        try (ResultSet rs = ps.executeQuery()) {
                            rs.next();
                            shardOf.put(ident, rs.getInt(1));
                        }
                    }
                }
                return null;
            });
            workers.add(registerNode());
            workers.add(registerNode());
        }

        private void randomOperation() throws SQLException {
            int roll = rnd.nextInt(116);
            if (roll < 28) {
                push();
            } else if (roll < 46) {
                claim();
            } else if (roll < 52) {
                complete();
            } else if (roll < 60) {
                failTask();
            } else if (roll < 63) {
                later();
            } else if (roll < 66) {
                suspendOrResume();
            } else if (roll < 68) {
                filterOrCancelActive();
            } else if (roll < 71) {
                if (rnd.nextInt(3) == 0) {
                    cancelPending();
                } else {
                    adminCancel();
                }
            } else if (roll < 74) {
                reviveOrDiscard();
            } else if (roll < 76) {
                runNow();
            } else if (roll < 78) {
                replay();
            } else if (roll < 85) {
                advanceClock();
            } else if (roll < 93) {
                housekeep();
            } else if (roll < 97) {
                loseNode();
            } else if (roll < 99) {
                pauseOrResume();
            } else if (roll < 105) {
                completeAndClaim();
            } else if (roll < 108) {
                reschedule();
            } else if (roll < 110) {
                reprioritize();
            } else if (roll < 113) {
                bulkQueue();
            } else {
                bulkDead();
            }
        }

        /** Per-id or bulk target over run_queue; returns the model rows the target would select. */
        private record QueueTarget(AdminTarget target, List<Row> rows, String desc) {}

        private QueueTarget queueTarget(java.util.function.Predicate<Row> eligible) {
            if (rnd.nextBoolean()) {
                long id = pickTaskId();
                Row row = queue.get(id);
                List<Row> rows = row != null && eligible.test(row) ? List.of(row) : List.of();
                return new QueueTarget(AdminTarget.ids(id), rows, "ids=" + id);
            }
            int t = rnd.nextInt(TOPICS.size());
            String ident = rnd.nextBoolean() ? pick(IDENTS) : null;
            VardeAdmin.QueueState state = switch (rnd.nextInt(4)) {
                case 0 -> VardeAdmin.QueueState.READY;
                case 1 -> VardeAdmin.QueueState.SCHEDULED;
                case 2 -> VardeAdmin.QueueState.ACTIVE;
                default -> null;
            };
            int limit = 1 + rnd.nextInt(3);
            VardeAdmin.Selector sel = VardeAdmin.Selector.builder(TOPICS.get(t).name())
                .identifier(ident).state(state).limit(limit).build();
            List<Row> rows = queue.values().stream()
                .filter(r -> r.topic == t && (ident == null || r.ident.equals(ident))
                    && (state == null || r.state == state.code()) && eligible.test(r))
                .limit(limit)
                .toList();
            return new QueueTarget(AdminTarget.selector(topicIds[t], sel), rows,
                "sel(%s ident=%s state=%s limit=%d)".formatted(TOPICS.get(t).name(), ident, state, limit));
        }

        private void reschedule() throws SQLException {
            long target = now + pick(List.of(-MINUTE, 0L, 2 * MINUTE, 5 * MINUTE));
            boolean future = target > now;
            // In the future: ready/scheduled tasks become scheduled at target; otherwise exactly runNow
            QueueTarget qt = queueTarget(future
                ? r -> (r.state == 0 || r.state == 2) && (r.runAt != target || r.state != 2)
                : r -> r.state == 2);
            note("reschedule %s runAt=%d".formatted(qt.desc(), target));
            Instant runAt = baseInstant.plusMillis(target);
            int got = op(c -> protocol.reschedule(c, qt.target(), runAt).affected());
            int newState = future ? 2 : 0;
            for (Row r : qt.rows()) {
                r.state = newState;
                r.runAt = future ? target : now;
                hit(newState == 2 ? "reschedule.scheduled" : "reschedule.ready");
            }
            expect("reschedule count", qt.rows().size(), got);
        }

        private void reprioritize() throws SQLException {
            int priority = rnd.nextInt(3);
            for (Row r : queue.values()) {
                if (TOPICS.get(r.topic).ordering() == Ordering.SINGULAR && (r.state == 0 || r.state == 2)
                    && r.priority != priority) {
                    hit("reprioritize.singular-skipped");
                    break;
                }
            }
            QueueTarget qt = queueTarget(r -> (r.state == 0 || r.state == 2) && r.priority != priority
                && TOPICS.get(r.topic).ordering() != Ordering.SINGULAR);
            note("reprioritize %s priority=%d".formatted(qt.desc(), priority));
            int got = op(c -> protocol.reprioritize(c, qt.target(), (short) priority).affected());
            for (Row r : qt.rows()) {
                r.priority = priority;
                hit("reprioritize");
            }
            expect("reprioritize count", qt.rows().size(), got);
        }

        private void bulkQueue() throws SQLException {
            int t = rnd.nextInt(TOPICS.size());
            String ident = rnd.nextBoolean() ? pick(IDENTS) : null;
            int limit = 1 + rnd.nextInt(3);
            boolean cancel = rnd.nextBoolean();
            VardeAdmin.Selector sel = VardeAdmin.Selector.builder(TOPICS.get(t).name())
                .identifier(ident).limit(limit).build();
            note("bulk %s %s ident=%s limit=%d".formatted(cancel ? "cancel" : "runNow", TOPICS.get(t).name(), ident, limit));
            AdminTarget target = AdminTarget.selector(topicIds[t], sel);
            int got = op(c -> cancel
                ? protocol.cancelTasks(c, target).affected()
                : protocol.runNow(c, target).affected());
            List<Row> rows = queue.values().stream()
                .filter(r -> r.topic == t && (ident == null || r.ident.equals(ident)))
                .filter(r -> cancel ? !(r.state == 1 && r.cancelRequested) : r.state == 2)
                .limit(limit)
                .toList();
            for (Row r : rows) {
                if (!cancel) {
                    r.state = 0;
                    r.runAt = now;
                    hit("bulk.run-now");
                } else if (r.state == 1) {
                    r.cancelRequested = true;
                    hit("bulk.cancel-request");
                } else {
                    finish(r, 2);
                    hit("bulk.cancel");
                }
            }
            expect(cancel ? "bulk cancel count" : "bulk run-now count", rows.size(), got);
        }

        private void bulkDead() throws SQLException {
            int t = rnd.nextInt(TOPICS.size());
            String ident = rnd.nextBoolean() ? pick(IDENTS) : null;
            int limit = 1 + rnd.nextInt(3);
            boolean revive = rnd.nextInt(3) != 0;
            VardeAdmin.Selector sel = VardeAdmin.Selector.builder(TOPICS.get(t).name())
                .identifier(ident).limit(limit).build();
            note("bulk %s %s ident=%s limit=%d".formatted(revive ? "revive" : "discard", TOPICS.get(t).name(), ident, limit));
            AdminTarget target = AdminTarget.selector(topicIds[t], sel);
            List<Long> newIds = new ArrayList<>();
            int got = op(c -> {
                int n = revive
                    ? protocol.reviveDeadLetters(c, target).affected()
                    : protocol.discardDeadLetters(c, target).affected();
                try (PreparedStatement ps = c.prepareStatement("SELECT task_id FROM varde.run_queue WHERE task_id > ? ORDER BY task_id")) {
                    ps.setLong(1, maxKnownId);
                    newIds.addAll(rows(ps, rs -> rs.getLong(1)));
                }
                return n;
            });
            List<Dead> hit = dead.values().stream()
                .filter(d -> d.topic() == t && (ident == null || d.ident().equals(ident)))
                .limit(limit)
                .toList();
            expect(revive ? "bulk revived count" : "bulk discarded count", hit.size(), got);
            applyReviveOrDiscard(revive, hit, newIds, revive ? "bulk.revive" : "bulk.discard");
        }

        private void push() throws SQLException {
            int t = rnd.nextInt(TOPICS.size());
            TopicConf conf = TOPICS.get(t);
            String ident = pick(IDENTS);
            int kind = rnd.nextInt(12);
            Insertion insertion;
            String dedup = null;
            if (kind == 9) {
                insertion = Insertion.APPEND;
                dedup = pick(DEDUPS);
            } else if (kind >= 6 && kind <= 8) {
                insertion = Insertion.COALESCE;
            } else if (kind == 10 && conf.replaceable()) {
                insertion = Insertion.REPLACE;
            } else if (kind == 11 && conf.replaceable()) {
                insertion = Insertion.REPLACE_WAITING;
            } else {
                insertion = Insertion.APPEND;
            }
            Insertion pushInsertion = insertion;
            String pushDedup = dedup;
            boolean coalesce = pushInsertion == Insertion.COALESCE;
            int priority = rnd.nextInt(4) == 0 ? 1 : 0;
            String fairnessKey = rnd.nextInt(4) == 0 ? SHARED_KEY : null;
            String systemMeta = fairnessKey != null ? "{\"fairness_key\": \"" + fairnessKey + "\"}" : "{}";
            long delay = switch (rnd.nextInt(5)) {
                case 3 -> MINUTE;
                case 4 -> 3 * MINUTE;
                default -> 0L;
            };
            Long ttl = switch (rnd.nextInt(8)) {
                case 0 -> 3 * MINUTE;
                case 1 -> 10 * MINUTE;
                default -> null;
            };
            String mode = pushDedup != null ? "dedup:" + pushDedup : pushInsertion.name().toLowerCase(java.util.Locale.ROOT);
            note("push %s %s %s prio=%d delay=%d ttl=%s key=%s".formatted(
                conf.name(), ident, mode, priority, delay, ttl, fairnessKey));

            Instant virtualNow = baseInstant.plusMillis(now);
            Instant runAtInstant = delay > 0 ? virtualNow.plusMillis(delay) : null;
            Instant expiresAtInstant = ttl != null ? virtualNow.plusMillis(ttl) : null;

            long id = op(c -> protocol.pushBatch(c, topicIds[t], List.of(new PostgresProtocol.EncodedPush(
                ident, "bin", new byte[] { 0 }, "{}", systemMeta, pushInsertion, (short) priority,
                pushDedup, runAtInstant, expiresAtInstant, null, null, null, null, false, null
            ))).getFirst().taskId());

            long runAt = now + delay;
            Long expiresAt = ttl != null ? now + ttl : null;
            if (pushDedup != null) {
                Row existing = queue.values().stream()
                    .filter(r -> r.topic == t && pushDedup.equals(r.dedup)).findFirst().orElse(null);
                if (existing != null) {
                    expect("dedup returns the queued task", existing.id, id);
                    hit("push.dedup-hit");
                    return;
                }
            } else if (coalesce) {
                Row existing = queue.values().stream()
                    .filter(r -> r.topic == t && r.ident.equals(ident) && r.coalescable && r.claims == 0
                        && (r.state == 0 || r.state == 2))
                    .findFirst().orElse(null);
                if (existing != null) {
                    expect("coalesce returns the queued task", existing.id, id);
                    existing.priority = Math.max(existing.priority, priority);
                    existing.runAt = Math.min(existing.runAt, runAt);
                    existing.state = existing.runAt <= now ? 0 : 2;
                    existing.expiresAt = expiresAt;
                    existing.fairnessKey = fairnessKey;
                    hit("push.coalesce-merge");
                    return;
                }
            } else if (insertion == Insertion.REPLACE) {
                List<Row> cleared = queue.values().stream()
                    .filter(r -> r.topic == t && r.ident.equals(ident) && (r.state == 0 || r.state == 2 || r.state == 3))
                    .toList();
                for (Row r : cleared) {
                    finish(r, 2);
                }
                List<Dead> clearedDead = dead.values().stream()
                    .filter(d -> d.topic() == t && d.ident().equals(ident))
                    .toList();
                for (Dead d : clearedDead) {
                    dead.remove(d.id());
                    outcomes.put(d.id(), new Outcome(2, d.topic(), d.ident(), d.fairnessKey()));
                    hit("push.replace-dead");
                }
                hit("push.replace");
            } else if (insertion == Insertion.REPLACE_WAITING) {
                List<Row> cleared = queue.values().stream()
                    .filter(r -> r.topic == t && r.ident.equals(ident) && (r.state == 0 || r.state == 2))
                    .toList();
                for (Row r : cleared) {
                    finish(r, 2);
                }
                hit("push.replace-waiting");
            }
            expectNewId(id);
            Row row = new Row(id, t, ident, coalesce, dedup);
            row.priority = priority;
            row.runAt = runAt;
            row.state = runAt <= now ? 0 : 2;
            row.expiresAt = expiresAt;
            row.fairnessKey = fairnessKey;
            queue.put(id, row);
            hit(row.state == 2 ? "push.delayed" : "push.append");
            if (fairnessKey != null && conf.fair()) {
                hit("push.fairness-key");
            }
        }

        private void claim() throws SQLException {
            int t = rnd.nextInt(TOPICS.size());
            long node = pickClaimingNode();
            int limit = 1 + rnd.nextInt(3);
            int startShard = rnd.nextInt(64);
            note("claim %s node=%d limit=%d shard=%d".formatted(TOPICS.get(t).name(), node, limit, startShard));
            if (TOPICS.get(t).sharded()) {
                // One auto-committed statement on the node's leased shards
                List<PostgresProtocol.ClaimedRow> rows = opAutoCommit(c -> protocol.claim(
                    c, topicIds[t], node, limit, startShard));
                checkShardedClaim(t, node, limit, rows);
                if (rows.isEmpty() && !TOPICS.get(t).fair() && isAlive(node) && !paused[t]) {
                    checkNothingClaimableOnHeldShards(t, node);
                }
                return;
            }
            List<String> got = op(c -> protocol.claim(c, topicIds[t], node, limit, startShard).stream()
                .sorted(Comparator.comparingLong(PostgresProtocol.ClaimedRow::taskId))
                .map(r -> r.taskId() + ":" + r.claimToken())
                .toList());
            expect("claimed tasks", modelFifoClaim(t, node, limit), got);
        }

        private void complete() throws SQLException {
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            note("complete " + tok);
            int got = op(c -> protocol.completeBatch(c, tok.node(), new long[] { tok.id() }, new int[] { tok.claims() }));
            Row row = matching(tok);
            int expected = 0;
            if (row != null) {
                finish(row, 1);
                expected = 1;
                hit("complete");
            }
            expect("completed count", expected, got);
        }

        private void failTask() throws SQLException {
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            int roll = rnd.nextInt(20);
            short kind = (short) (roll < 10 ? 0 : (roll < 15 ? 1 : 2));
            Long retryMs = switch (rnd.nextInt(10)) {
                case 7 -> 0L;
                case 8, 9 -> 2 * MINUTE;
                default -> null;
            };
            note("fail %s kind=%d retryMs=%s".formatted(tok, kind, retryMs));
            List<String> got = op(c -> protocol.failBatchDetailed(
                c, tok.node(), new long[] { tok.id() }, new int[] { tok.claims() },
                new short[] { kind }, new String[] { "err" }, new Long[] { retryMs }
            ).stream()
                .map(o -> o.taskId() + ":" + o.dead() + ":"
                    + (o.nextRun() != null ? Duration.between(baseInstant, o.nextRun()).toMillis() : null))
                .toList());

            List<String> expected = new ArrayList<>();
            Row row = matching(tok);
            if (row != null) {
                TopicConf conf = TOPICS.get(row.topic);
                if (row.cancelRequested && kind != 2) {
                    finish(row, 2);
                    expected.add(row.id + ":false:null");
                    hit("fail.cancel-honoured");
                } else {
                    int newFailures = kind == 1 ? row.failures : row.failures + 1;
                    Long firstFail = row.firstFailedAt;
                    if (kind != 1 && firstFail == null) {
                        firstFail = now;
                    }
                    Long budget = conf.budgetMs();
                    boolean overBudget = budget != null && firstFail != null && now - firstFail >= budget;
                    boolean isDead = kind == 2 || (kind == 0 && (newFailures >= conf.attempts() || overBudget));
                    if (isDead) {
                        hit(kind == 0 && newFailures < conf.attempts() ? "fail.budget" : "fail.dead");
                        queue.remove(row.id);
                        dead.put(row.id, new Dead(row.id, row.topic, row.ident, row.claims, newFailures, row.fairnessKey));
                        expected.add(row.id + ":true:null");
                    } else {
                        long delayMs;
                        if (retryMs != null) {
                            delayMs = Math.max(0, retryMs);
                        } else {
                            int exp = Math.min(60, Math.max(0, newFailures - 1));
                            double raw = conf.multiplier() <= 1.0
                                ? conf.initialMs()
                                : conf.initialMs() * Math.pow(conf.multiplier(), exp);
                            raw = Math.min(conf.maxMs(), raw);
                            delayMs = Math.max(0, Math.min(conf.maxMs(), (long) raw));
                        }
                        row.state = delayMs == 0 ? 0 : 2;
                        row.node = null;
                        row.failures = newFailures;
                        row.firstFailedAt = firstFail;
                        row.runAt = now + delayMs;
                        row.cancelRequested = false;
                        expected.add(row.id + ":false:" + row.runAt);
                        hit("fail.retry");
                    }
                }
            }
            expect("fail result", expected, got);
        }

        private void later() throws SQLException {
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            long delay = rnd.nextBoolean() ? 0 : 2 * MINUTE;
            note("later %s delay=%d".formatted(tok, delay));
            int got = op(c -> protocol.laterBatch(c, tok.node(), new long[] { tok.id() },
                new int[] { tok.claims() }, new long[] { delay * 1_000L }));
            Row row = matching(tok);
            int expected = 0;
            if (row != null) {
                if (row.cancelRequested) {
                    finish(row, 2);
                } else {
                    row.runAt = now + delay;
                    row.state = row.runAt <= now ? 0 : 2;
                    row.node = null;
                }
                expected = 1;
                hit("later");
            }
            expect("later count", expected, got);
        }

        private void suspendOrResume() throws SQLException {
            List<Row> suspended = queue.values().stream().filter(r -> r.state == 3).toList();
            if (!suspended.isEmpty() && rnd.nextBoolean()) {
                Row target = suspended.get(rnd.nextInt(suspended.size()));
                note("resumeSuspended #" + target.id);
                int got = op(c -> protocol.resumeSuspended(c, AdminTarget.ids(target.id)).affected());
                target.state = 0;
                target.runAt = now;
                expect("resumeSuspended count", 1, got);
                hit("resume-suspended");
                return;
            }
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            note("suspend " + tok);
            int got = op(c -> protocol.suspendBatch(c, tok.node(), new long[] { tok.id() },
                new int[] { tok.claims() }, new String[] { "hold" }));
            Row row = matching(tok);
            int expected = 0;
            if (row != null) {
                if (row.cancelRequested) {
                    finish(row, 2);
                } else {
                    row.state = 3;
                    row.node = null;
                }
                expected = 1;
                hit("suspend");
            }
            expect("suspend count", expected, got);
        }

        private void filterOrCancelActive() throws SQLException {
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            boolean filter = rnd.nextBoolean();
            note((filter ? "filter " : "cancelActive ") + tok);
            int got = op(c -> filter
                ? protocol.filterBatch(c, tok.node(), new long[] { tok.id() }, new int[] { tok.claims() }, new String[] { "skip" })
                : protocol.cancelActiveBatch(c, tok.node(), new long[] { tok.id() }, new int[] { tok.claims() }));
            Row row = matching(tok);
            int expected = 0;
            if (row != null) {
                finish(row, filter ? 5 : 2);
                expected = 1;
                hit(filter ? "filter" : "cancel.active");
            }
            expect("filter/cancel count", expected, got);
        }

        private void adminCancel() throws SQLException {
            List<Row> active = queue.values().stream().filter(r -> r.state == 1).toList();
            long id = !active.isEmpty() && rnd.nextBoolean()
                ? active.get(rnd.nextInt(active.size())).id
                : pickTaskId();
            note("adminCancel " + id);
            int got = op(c -> protocol.cancelTasks(c, new long[] { id }).affected());
            Row row = queue.get(id);
            int expected = 0;
            if (row != null) {
                if (row.state == 1) {
                    row.cancelRequested = true;
                    hit("cancel.request");
                } else {
                    finish(row, 2);
                    hit("cancel.queued");
                }
                expected = 1;
            }
            expect("cancel count", expected, got);
        }

        private void cancelPending() throws SQLException {
            int t = rnd.nextInt(TOPICS.size());
            String ident = pick(IDENTS);
            note("cancelPending t" + t + " " + ident);
            int got = op(c -> protocol.cancelPending(c, topicIds[t], ident));
            List<Row> waiting = queue.values().stream()
                .filter(r -> r.topic == t && r.ident.equals(ident) && r.claims == 0 && (r.state == 0 || r.state == 2))
                .toList();
            for (Row r : waiting) {
                finish(r, 2);
            }
            if (!waiting.isEmpty()) {
                hit("cancel.pending");
            }
            expect("cancelPending count", waiting.size(), got);
        }

        private void reviveOrDiscard() throws SQLException {
            List<Long> ids = new ArrayList<>();
            for (long id : dead.keySet()) {
                if (rnd.nextInt(3) == 0) {
                    ids.add(id);
                }
            }
            if (rnd.nextInt(4) == 0) {
                ids.add(-1L);
            }
            if (ids.isEmpty()) {
                return;
            }
            boolean revive = rnd.nextInt(3) != 0;
            note((revive ? "revive " : "discard ") + ids);
            long[] arr = ids.stream().mapToLong(Long::longValue).toArray();
            List<Long> newIds = new ArrayList<>();
            int got = op(c -> {
                int n = revive
                    ? protocol.reviveDeadLetters(c, arr).affected()
                    : protocol.discardDeadLetters(c, arr).affected();
                try (PreparedStatement ps = c.prepareStatement("SELECT task_id FROM varde.run_queue WHERE task_id > ? ORDER BY task_id")) {
                    ps.setLong(1, maxKnownId);
                    newIds.addAll(rows(ps, rs -> rs.getLong(1)));
                }
                return n;
            });

            List<Dead> hit = new ArrayList<>();
            for (long id : ids.stream().sorted().toList()) {
                Dead d = dead.get(id);
                if (d != null) {
                    hit.add(d);
                }
            }
            expect(revive ? "revived count" : "discarded count", hit.size(), got);
            applyReviveOrDiscard(revive, hit, newIds, revive ? "revive" : "discard");
        }

        private void applyReviveOrDiscard(boolean revive, List<Dead> hit, List<Long> newIds, String path) {
            if (revive) {
                expect("revived task count", hit.size(), newIds.size());
                for (int i = 0; i < hit.size(); i++) {
                    Dead d = hit.get(i);
                    long newId = newIds.get(i);
                    expectNewId(newId);
                    dead.remove(d.id());
                    Row row = new Row(newId, d.topic(), d.ident(), false, null);
                    row.fairnessKey = d.fairnessKey();
                    row.priority = 1;
                    row.runAt = now;
                    queue.put(newId, row);
                    hit(path);
                }
            } else {
                expect("discard creates no tasks", List.of(), newIds);
                for (Dead d : hit) {
                    dead.remove(d.id());
                    outcomes.put(d.id(), new Outcome(4, d.topic(), d.ident(), d.fairnessKey()));
                    hit(path);
                }
            }
        }

        private void runNow() throws SQLException {
            long id = pickTaskId();
            note("runNow " + id);
            int got = op(c -> protocol.runNow(c, new long[] { id }).affected());
            Row row = queue.get(id);
            int expected = 0;
            if (row != null && row.state == 2) {
                row.state = 0;
                row.runAt = now;
                expected = 1;
                hit("run-now");
            }
            expect("run-now count", expected, got);
        }

        private void replay() throws SQLException {
            if (outcomes.isEmpty()) {
                return;
            }
            List<Long> ids = new ArrayList<>(outcomes.keySet());
            long id = ids.get(rnd.nextInt(ids.size()));
            note("replay " + id);
            long got = op(c -> {
                Instant completedAt;
                try (PreparedStatement ps = c.prepareStatement("SELECT completed_at FROM varde.task_outcome WHERE task_id = ?")) {
                    ps.setLong(1, id);
                    try (ResultSet rs = ps.executeQuery()) {
                        rs.next();
                        completedAt = rs.getTimestamp(1).toInstant();
                    }
                }
                return protocol.replayOutcome(c, id, completedAt).map(PostgresProtocol.NewTask::taskId).orElse(-1L);
            });
            Outcome o = Objects.requireNonNull(outcomes.get(id));
            expectNewId(got);
            Row row = new Row(got, o.topic(), o.ident(), false, null);
            row.fairnessKey = o.fairnessKey();
            row.runAt = now;
            queue.put(got, row);
            hit("replay");
        }

        private void advanceClock() {
            long by = pick(List.of(MINUTE, 2 * MINUTE, 3 * MINUTE, 5 * MINUTE));
            note("advanceClock " + by);
            now += by;
        }

        private void housekeep() throws SQLException {
            note("housekeep");
            String got = op(c -> {
                var r = protocol.promoteAndExpire(c, 500);
                return r.promoted() + "/" + r.expiredTtl() + "/" + r.requeued();
            });

            int promoted = 0;
            for (Row r : queue.values()) {
                if (r.state == 2 && r.runAt <= now) {
                    r.state = 0;
                    promoted++;
                    hit("housekeep.promoted");
                }
            }
            int expired = 0;
            for (Row r : List.copyOf(queue.values())) {
                if ((r.state == 0 || r.state == 2) && r.expiresAt != null && r.expiresAt <= now) {
                    finish(r, 3);
                    expired++;
                    hit("housekeep.expired");
                }
            }
            int requeued = 0;
            for (Row r : List.copyOf(queue.values())) {
                if (r.state != 1 || r.node == null || isAlive(r.node)) {
                    continue;
                }
                if (r.leaseRequeues >= Math.max(5, TOPICS.get(r.topic).attempts())) {
                    queue.remove(r.id);
                    dead.put(r.id, new Dead(r.id, r.topic, r.ident, r.claims, r.failures, r.fairnessKey));
                    hit("housekeep.crash-loop");
                } else if (r.cancelRequested) {
                    finish(r, 2);
                } else {
                    r.state = 0;
                    r.node = null;
                    r.leaseRequeues++;
                    requeued++;
                    hit("housekeep.requeued");
                }
            }
            for (Map.Entry<Long, NodeState> e : nodes.entrySet()) {
                NodeState n = e.getValue();
                long nodeId = e.getKey();
                if (!n.stopped && n.expiresAt <= now
                    && queue.values().stream().noneMatch(r -> r.state == 1 && Objects.equals(r.node, nodeId))) {
                    n.stopped = true;
                    hit("housekeep.node-stopped");
                }
            }
            expect("housekeep promoted/expired/requeued", promoted + "/" + expired + "/" + requeued, got);
        }

        private void loseNode() throws SQLException {
            List<Row> held = queue.values().stream()
                .filter(r -> r.state == 1 && r.node != null && workers.contains(r.node)).toList();
            int slot = rnd.nextInt(workers.size());
            if (!held.isEmpty() && rnd.nextInt(4) != 0) {
                List<Row> cancelling = held.stream().filter(r -> r.cancelRequested).toList();
                Row victim = !cancelling.isEmpty() && rnd.nextBoolean()
                    ? cancelling.getFirst()
                    : held.stream().max(Comparator.comparingInt((Row r) -> r.leaseRequeues)
                        .thenComparingLong(r -> -r.id)).orElseThrow();
                slot = workers.indexOf(Objects.requireNonNull(victim.node));
            }
            long node = workers.get(slot);
            boolean crash = rnd.nextInt(3) != 0;
            note((crash ? "lease lost on node " : "unregister node ") + node);
            if (crash) {
                Instant expiredAt = baseInstant.plusMillis(now - MINUTE);
                op(c -> {
                    try (PreparedStatement ps = c.prepareStatement(
                        "UPDATE varde.node SET expires_at = ? WHERE id = ?")) {
                        ps.setTimestamp(1, Timestamp.from(expiredAt));
                        ps.setLong(2, node);
                        ps.executeUpdate();
                    }
                    return null;
                });
                Objects.requireNonNull(nodes.get(node)).expiresAt = now - MINUTE;
            } else {
                int got = op(c -> protocol.unregisterNode(c, node));
                NodeState n = Objects.requireNonNull(nodes.get(node));
                n.stopped = true;
                n.expiresAt = Math.min(n.expiresAt, now);
                int expected = 0;
                for (Row r : List.copyOf(queue.values())) {
                    if (r.state == 1 && Objects.equals(r.node, node)) {
                        if (r.cancelRequested) {
                            finish(r, 2);
                        } else {
                            r.state = 0;
                            r.node = null;
                            expected++;
                            hit("unregister.requeued");
                        }
                    }
                }
                expect("unregister requeued", expected, got);
            }
            workers.set(slot, registerNode());
        }

        private void pauseOrResume() throws SQLException {
            int t = rnd.nextInt(TOPICS.size());
            boolean pause = paused[t] ? rnd.nextInt(5) == 0 : rnd.nextBoolean();
            note((pause ? "pause " : "resume ") + TOPICS.get(t).name());
            boolean got = op(c -> pause ? protocol.pauseTopic(c, topicIds[t]) : protocol.resumeTopic(c, topicIds[t]));
            boolean changed = paused[t] != pause;
            paused[t] = pause;
            expect("pause/resume changed state", changed, got);
        }

        private void completeAndClaim() throws SQLException {
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            int anyTopic = rnd.nextInt(TOPICS.size());
            Row active = queue.get(tok.id());
            int t = active != null ? active.topic : anyTopic;
            int limit = 1 + rnd.nextInt(3);
            int startShard = rnd.nextInt(64);
            note("completeAndClaim %s then claim %s limit=%d shard=%d".formatted(tok, TOPICS.get(t).name(), limit, startShard));
            // A forged node id cannot lease shards (singular_shard.node_id references varde.node): such a token
            // goes the transactional way, which fences it before claiming anything
            if (TOPICS.get(t).sharded() && nodes.containsKey(tok.node()) && rnd.nextBoolean()) {
                completeAndClaimFused(tok, t, limit, startShard);
                return;
            }
            @Nullable List<String> got;
            try {
                got = op(c -> protocol.completeAndClaim(
                    c, tok.node(), new long[] { tok.id() }, new int[] { tok.claims() }, topicIds[t], limit
                ).stream()
                    .sorted(Comparator.comparingLong(PostgresProtocol.ClaimedRow::taskId))
                    .map(r -> r.taskId() + ":" + r.claimToken())
                    .toList());
            } catch (SQLException e) {
                if (!"P0409".equals(e.getSQLState())) {
                    throw e;
                }
                got = null;
            }
            Row row = matching(tok);
            if (row == null) {
                expect("fenced complete_and_claim rolls back", null, got);
                hit("complete-and-claim.rolled-back");
                return;
            }
            finish(row, 1);
            hit("complete-and-claim.ok");
            if (TOPICS.get(t).sharded()) {
                expect("transactional complete_and_claim of a sharded topic claims nothing", List.of(), got);
                hit("complete-and-claim.transactional");
            } else {
                expect("complete_and_claim claimed tasks", modelFifoClaim(t, tok.node(), limit), got);
            }
        }

        // -------------------------------------------------------------------------------------------
        // Model claim (mirrors TaskClaimer)
        // -------------------------------------------------------------------------------------------

        private List<String> modelFifoClaim(int t, long nodeId, int limit) {
            hitUnclaimable(t, nodeId);
            if (!isAlive(nodeId) || paused[t]) {
                return List.of();
            }
            List<Row> picked = new ArrayList<>();
            for (Row r : ready(t).sorted(CLAIM_ORDER).limit(limit).toList()) {
                activate(r, nodeId, picked);
            }
            return picked.stream().sorted(Comparator.comparingLong(r -> r.id)).map(r -> r.id + ":" + r.claims).toList();
        }

        private void hitUnclaimable(int t, long nodeId) {
            if (ready(t).findAny().isPresent()) {
                if (!isAlive(nodeId)) {
                    hit("claim.dead-node");
                } else if (paused[t]) {
                    hit("claim.paused");
                }
            }
        }

        /**
         * The fused SINGULAR or FAIR {@code completeAndClaim}, as a worker runs it: one auto-committed statement,
         * falling back to the transactional one (which only completes) when the lean statement declines.
         */
        private void completeAndClaimFused(Token tok, int t, int limit, int startShard) throws SQLException {
            long[] ids = { tok.id() };
            int[] claims = { tok.claims() };
            @Nullable List<PostgresProtocol.ClaimedRow> got;
            boolean lean = true;
            try {
                got = opAutoCommit(c -> protocol.completeAndClaimSingularSingleStatement(
                    c, tok.node(), ids, claims, topicIds[t], limit, startShard, true));
                if (got == null) {
                    lean = false;
                    got = op(c -> protocol.completeAndClaim(c, tok.node(), ids, claims, topicIds[t], limit));
                }
            } catch (SQLException e) {
                if (!"P0409".equals(e.getSQLState())) {
                    throw e;
                }
                got = null;
            }
            Row row = matching(tok);
            if (row == null) {
                expect("fenced complete_and_claim rolls back", null, got == null ? null : claimedTokens(got));
                hit("complete-and-claim.rolled-back");
                return;
            }
            if (got == null) {
                fail("complete_and_claim of a live token was fenced");
                return;
            }
            finish(row, 1);
            hit("complete-and-claim.ok");
            hit("complete-and-claim.fused");
            if (lean) {
                hit("complete-and-claim.fused-lean");
                checkShardedClaim(t, tok.node(), limit, got);
            } else {
                expect("transactional complete_and_claim of a sharded topic claims nothing", List.of(), claimedTokens(got));
            }
        }

        private void checkShardedClaim(int t, long nodeId, int limit, List<PostgresProtocol.ClaimedRow> rows) {
            hitUnclaimable(t, nodeId);
            if (TOPICS.get(t).fair()) {
                checkFairClaim(t, nodeId, limit, rows);
            } else {
                checkSingularClaim(t, nodeId, limit, rows);
            }
        }

        /**
         * Which shards a SINGULAR claim searches depends on the node's leases, so the model checks what any correct
         * claim must satisfy instead of predicting the rows: each row is the first one of its key that may run now,
         * so no key gets two, and no more than {@code limit} rows are claimed. It then applies the claim.
         */
        private void checkSingularClaim(int t, long nodeId, int limit, List<PostgresProtocol.ClaimedRow> rows) {
            List<String> got = claimedTokens(rows);
            if (!isAlive(nodeId) || paused[t]) {
                expect("SINGULAR claim on a dead node or paused topic", List.of(), got);
                return;
            }
            if (rows.size() > limit) {
                fail("SINGULAR claim took " + rows.size() + " rows, limit " + limit + ": " + got);
            }
            Map<Long, Row> heads = singularHeads(t);
            List<Row> picked = new ArrayList<>();
            for (PostgresProtocol.ClaimedRow c : rows) {
                Row r = heads.remove(c.taskId());
                if (r == null) {
                    fail("SINGULAR claim took #" + c.taskId() + ", which is not the next task of its key: " + got);
                    return;
                }
                activate(r, nodeId, picked);
                expect("claim token of #" + r.id, r.claims, c.claimToken());
                hit("claim.singular");
            }
        }

        /**
         * A worker idles after an empty claim, so one may only come back empty when nothing can run on the shards
         * the node holds. Tasks on another node's shards are that node's to claim.
         */
        private void checkNothingClaimableOnHeldShards(int t, long nodeId) throws SQLException {
            Map<Long, Row> heads = singularHeads(t);
            List<Integer> held;
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT lane_shard FROM varde.singular_shard WHERE topic_id = ? AND node_id = ? AND lease_until > ?")) {
                ps.setInt(1, topicIds[t]);
                ps.setLong(2, nodeId);
                ps.setTimestamp(3, Timestamp.from(baseInstant.plusMillis(now + 1_000)));
                held = rows(ps, rs -> rs.getInt(1));
            }
            expect("claimable tasks left behind by an empty SINGULAR claim", List.of(),
                heads.values().stream().filter(r -> held.contains(shard(r.ident))).map(r -> r.id).toList());
            hit("claim.singular-empty");
        }

        /**
         * FAIR leaves which keys a claim serves to the node's shard leases and its rotating key cursor, so the
         * model checks what any correct claim must satisfy instead of predicting the rows: each row was ready, a
         * key's tasks are taken in its own (priority, id) order, no key goes over the limit, and no more than
         * {@code limit} rows are claimed. It then applies the claim.
         */
        private void checkFairClaim(int t, long nodeId, int limit, List<PostgresProtocol.ClaimedRow> rows) {
            TopicConf conf = TOPICS.get(t);
            List<String> got = claimedTokens(rows);
            if (!isAlive(nodeId) || paused[t] || limit <= 0) {
                expect("FAIR claim on a dead node or paused topic", List.of(), got);
                return;
            }
            Map<String, List<Row>> readyByKey = new TreeMap<>();
            ready(t).sorted(CLAIM_ORDER).forEach(r -> readyByKey.computeIfAbsent(fairnessKeyOf(r), k -> new ArrayList<>()).add(r));
            Integer cap = conf.maxPerKey();
            if (cap != null && readyByKey.keySet().stream().anyMatch(k -> activeFor(t, k) >= cap)) {
                hit("claim.fair-at-limit");
            }
            if (rows.size() > limit) {
                fail("FAIR claim took " + rows.size() + " rows, limit " + limit + ": " + got);
            }
            Map<String, List<Row>> claimedByKey = new TreeMap<>();
            for (PostgresProtocol.ClaimedRow c : rows) {
                Row r = queue.get(c.taskId());
                if (r == null || r.topic != t || r.state != 0) {
                    fail("FAIR claim took #" + c.taskId() + ", which is not ready in " + conf.name());
                    return;
                }
                if (c.claimToken() != r.claims + 1) {
                    fail("FAIR claim of #" + r.id + " returned claim token " + c.claimToken() + ", expected " + (r.claims + 1));
                }
                claimedByKey.computeIfAbsent(fairnessKeyOf(r), k -> new ArrayList<>()).add(r);
            }
            for (Map.Entry<String, List<Row>> e : claimedByKey.entrySet()) {
                List<Row> mine = e.getValue().stream().sorted(CLAIM_ORDER).toList();
                List<Row> line = Objects.requireNonNull(readyByKey.get(e.getKey()));
                expect("FAIR claim takes key " + e.getKey() + "'s tasks in order",
                    line.subList(0, mine.size()).stream().map(r -> r.id).toList(), mine.stream().map(r -> r.id).toList());
                if (cap != null && activeFor(t, e.getKey()) + mine.size() > cap) {
                    fail("FAIR claim put key " + e.getKey() + " over its limit " + cap + ": " + got);
                }
                if (activeFor(t, e.getKey()) + mine.size() > 1) {
                    hit("claim.fair-same-key");
                }
            }
            List<Row> picked = new ArrayList<>();
            for (PostgresProtocol.ClaimedRow c : rows) {
                activate(Objects.requireNonNull(queue.get(c.taskId())), nodeId, picked);
                hit("claim.fair");
            }
        }

        private long activeFor(int t, String key) {
            return queue.values().stream().filter(r -> r.topic == t && r.state == 1 && fairnessKeyOf(r).equals(key)).count();
        }

        private static String fairnessKeyOf(Row r) {
            return r.fairnessKey != null ? r.fairnessKey : r.ident;
        }

        private static List<String> claimedTokens(List<PostgresProtocol.ClaimedRow> rows) {
            return rows.stream()
                .sorted(Comparator.comparingLong(PostgresProtocol.ClaimedRow::taskId))
                .map(r -> r.taskId() + ":" + r.claimToken())
                .toList();
        }

        /** The task of each key that a SINGULAR claim may take now, by id. */
        private Map<Long, Row> singularHeads(int t) {
            LaneBlocking lb = TOPICS.get(t).laneBlocking();
            for (Row q : ready(t).toList()) {
                if (queue.values().stream().anyMatch(o -> o.topic == t && o.ident.equals(q.ident)
                    && (o.state == 1 || (o.state == 2 && o.claims > 0 && CLAIM_ORDER.compare(o, q) < 0)))) {
                    hit("claim.singular-blocked");
                }
                if (lb != LaneBlocking.NONE
                    && dead.values().stream().anyMatch(d -> d.topic() == t && d.ident().equals(q.ident))) {
                    hit("claim.lane-blocked-dead");
                }
                if (lb == LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED
                    && queue.values().stream().anyMatch(s -> s.topic == t && s.ident.equals(q.ident) && s.state == 3)) {
                    hit("claim.lane-blocked-suspended");
                }
            }
            Map<String, Row> heads = new TreeMap<>();
            ready(t)
                .filter(q -> queue.values().stream().noneMatch(a -> a.topic == t && a.ident.equals(q.ident) && a.state == 1))
                .filter(q -> queue.values().stream().noneMatch(w -> w.topic == t && w.ident.equals(q.ident)
                    && w.state == 2 && w.claims > 0 && CLAIM_ORDER.compare(w, q) < 0))
                .filter(q -> lb == LaneBlocking.NONE
                    || dead.values().stream().noneMatch(d -> d.topic() == t && d.ident().equals(q.ident)))
                .filter(q -> lb != LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED
                    || queue.values().stream().noneMatch(s -> s.topic == t && s.ident.equals(q.ident) && s.state == 3))
                .sorted(CLAIM_ORDER)
                .forEach(q -> heads.putIfAbsent(q.ident, q));
            Map<Long, Row> byId = new TreeMap<>();
            heads.values().forEach(q -> byId.put(q.id, q));
            return byId;
        }

        private Stream<Row> ready(int t) {
            return queue.values().stream().filter(r -> r.topic == t && r.state == 0);
        }

        private void activate(Row r, long nodeId, List<Row> picked) {
            hit("claim.task");
            r.state = 1;
            r.node = nodeId;
            r.claims++;
            picked.add(r);
        }

        private void finish(Row r, int outcome) {
            queue.remove(r.id);
            if (outcome != 1 || TOPICS.get(r.topic).succeededRetentionDays() > 0) {
                outcomes.put(r.id, new Outcome(outcome, r.topic, r.ident, r.fairnessKey));
            }
        }

        private boolean isAlive(long nodeId) {
            NodeState n = nodes.get(nodeId);
            return n != null && !n.stopped && n.expiresAt > now;
        }

        // -------------------------------------------------------------------------------------------
        // Comparing Postgres with the model
        // -------------------------------------------------------------------------------------------

        private void verify() throws SQLException {
            List<String> dbQueue;
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT task_id, topic_id, identifier, state, claims, failures, priority, node_id, coalescable, "
                    + "dedup_key, lease_requeues, cancel_requested_at IS NOT NULL, "
                    + "(extract(epoch FROM (run_at - ?)) * 1000)::bigint, "
                    + "(extract(epoch FROM (expires_at - ?)) * 1000)::bigint, "
                    + "(extract(epoch FROM (first_failed_at - ?)) * 1000)::bigint, lane_shard, fairness_key "
                    + "FROM varde.run_queue ORDER BY task_id")) {
                Timestamp baseTs = Timestamp.from(baseInstant);
                ps.setTimestamp(1, baseTs);
                ps.setTimestamp(2, baseTs);
                ps.setTimestamp(3, baseTs);
                dbQueue = rows(ps, rs -> String.join(" ",
                    "#" + rs.getLong(1), "t" + rs.getShort(2), rs.getString(3), "s" + rs.getInt(4),
                    "c" + rs.getInt(5), "f" + rs.getInt(6), "p" + rs.getInt(7), "n" + nullableLong(rs, 8),
                    rs.getBoolean(9) ? "coalescable" : "-", "d" + rs.getString(10),
                    "lr" + rs.getInt(11), rs.getBoolean(12) ? "cancel" : "-", "run" + rs.getLong(13),
                    "exp" + nullableLong(rs, 14), "ff" + nullableLong(rs, 15), "ls" + nullableLong(rs, 16),
                    "fk" + rs.getString(17)));
            }
            List<String> modelQueue = queue.values().stream().map(r -> String.join(" ",
                "#" + r.id, "t" + topicIds[r.topic], r.ident, "s" + r.state, "c" + r.claims, "f" + r.failures,
                "p" + r.priority, "n" + r.node, r.coalescable ? "coalescable" : "-", "d" + r.dedup,
                "lr" + r.leaseRequeues, r.cancelRequested ? "cancel" : "-", "run" + r.runAt, "exp" + r.expiresAt,
                "ff" + r.firstFailedAt, "ls" + laneShardOf(r), "fk" + (TOPICS.get(r.topic).fair() ? fairnessKeyOf(r) : null)))
                .toList();
            expect("run_queue", modelQueue, dbQueue);

            List<String> dbDead;
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT task_id, topic_id, identifier, claims, failures FROM varde.dead_letter ORDER BY task_id")) {
                dbDead = rows(ps, rs -> String.join(" ", "#" + rs.getLong(1), "t" + rs.getShort(2), rs.getString(3),
                    "c" + rs.getInt(4), "f" + rs.getInt(5)));
            }
            List<String> modelDead = dead.values().stream().map(d -> String.join(" ", "#" + d.id(), "t" + topicIds[d.topic()],
                d.ident(), "c" + d.claims(), "f" + d.failures())).toList();
            expect("dead_letter", modelDead, dbDead);

            List<String> dbOutcomes;
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT task_id, outcome, topic_id, identifier FROM varde.task_outcome ORDER BY task_id")) {
                dbOutcomes = rows(ps, rs -> "#" + rs.getLong(1) + " o" + rs.getShort(2) + " t" + rs.getShort(3) + " " + rs.getString(4));
            }
            List<String> modelOutcomes = outcomes.entrySet().stream()
                .map(e -> "#" + e.getKey() + " o" + e.getValue().code() + " t" + topicIds[e.getValue().topic()] + " " + e.getValue().ident())
                .toList();
            expect("task_outcome", modelOutcomes, dbOutcomes);

            List<String> dbNodes;
            try (PreparedStatement ps = conn.prepareStatement("SELECT id, stopped_at IS NOT NULL FROM varde.node ORDER BY id")) {
                dbNodes = rows(ps, rs -> rs.getLong(1) + (rs.getBoolean(2) ? " stopped" : " running"));
            }
            List<String> modelNodes = nodes.entrySet().stream()
                .map(e -> e.getKey() + (e.getValue().stopped ? " stopped" : " running")).toList();
            expect("nodes", modelNodes, dbNodes);
        }

        // -------------------------------------------------------------------------------------------
        // Helpers
        // -------------------------------------------------------------------------------------------

        private record Token(long id, int claims, long node) {
            @Override
            public String toString() {
                return "#" + id + "/c" + claims + "/n" + node;
            }
        }

        private @Nullable Token activeToken() {
            List<Row> active = queue.values().stream().filter(r -> r.state == 1).toList();
            if (active.isEmpty()) {
                if (outcomes.isEmpty() || rnd.nextInt(3) != 0) {
                    return null;
                }
                long finished = new ArrayList<>(outcomes.keySet()).get(rnd.nextInt(outcomes.size()));
                return new Token(finished, 1, workers.getFirst());
            }
            Row r = active.get(rnd.nextInt(active.size()));
            long node = Objects.requireNonNull(r.node);
            return switch (rnd.nextInt(10)) {
                case 0 -> new Token(r.id, r.claims - 1, node);
                case 1 -> new Token(r.id, r.claims, node + 1_000_000);
                default -> new Token(r.id, r.claims, node);
            };
        }

        private @Nullable Row matching(Token tok) {
            Row r = queue.get(tok.id());
            if (r != null && r.state == 1 && r.claims == tok.claims() && Objects.equals(r.node, tok.node())) {
                return r;
            }
            hit("fence.refused");
            return null;
        }

        private long pickTaskId() {
            if (queue.isEmpty() || rnd.nextInt(8) == 0) {
                return -1L;
            }
            List<Long> ids = new ArrayList<>(queue.keySet());
            return ids.get(rnd.nextInt(ids.size()));
        }

        private long pickClaimingNode() {
            if (rnd.nextInt(10) == 0) {
                List<Long> all = new ArrayList<>(nodes.keySet());
                return all.get(rnd.nextInt(all.size()));
            }
            return workers.get(rnd.nextInt(workers.size()));
        }

        private long registerNode() throws SQLException {
            long id = op(c -> protocol.registerNode(c, "rnd-node", Duration.ofMillis(LEASE_MS)));
            nodes.put(id, new NodeState(now + LEASE_MS));
            return id;
        }

        private @Nullable Integer laneShardOf(Row r) {
            return switch (TOPICS.get(r.topic).ordering()) {
                case FIFO -> null;
                case SINGULAR -> shard(r.ident);
                case FAIR -> shard(fairnessKeyOf(r));
            };
        }

        /** Runs {@code work} with {@code autoCommit = true}, each statement on its own, at the model's clock. */
        private <R> R opAutoCommit(SqlWork<R> work) throws SQLException {
            conn.setAutoCommit(true);
            Instant dbNow;
            try (PreparedStatement ps = conn.prepareStatement("SELECT clock_timestamp()");
                 ResultSet rs = ps.executeQuery()) {
                rs.next();
                dbNow = rs.getTimestamp(1).toInstant();
            }
            currentOffset = Duration.between(dbNow, baseInstant.plusMillis(now));
            return work.run(conn);
        }

        private <R> R op(SqlWork<R> work) throws SQLException {
            conn.setAutoCommit(false);
            try {
                Instant dbTxNow;
                try (PreparedStatement ps = conn.prepareStatement("SELECT now()");
                     ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    dbTxNow = rs.getTimestamp(1).toInstant();
                }
                currentOffset = Duration.between(dbTxNow, baseInstant.plusMillis(now));
                R result = work.run(conn);
                conn.commit();
                return result;
            } catch (SQLException | RuntimeException e) {
                conn.rollback();
                throw e;
            } finally {
                conn.setAutoCommit(true);
            }
        }

        private void expectNewId(long id) {
            if (id <= maxKnownId) {
                fail("expected a new task id above " + maxKnownId + " but got " + id);
            }
            maxKnownId = id;
        }

        private void expect(String what, @Nullable Object expected, @Nullable Object actual) {
            if (!Objects.equals(expected, actual)) {
                fail(what + " differs from the model\n  model:    " + expected + "\n  postgres: " + actual);
            }
        }

        private void fail(String message) {
            int from = Math.max(0, history.size() - 40);
            throw new AssertionError("Seed " + seed + ", step " + step + ": " + message
                + "\nLast operations (replay with -Dvarde.random.seeds=" + seed + " -Dvarde.random.steps=" + step + "):\n  "
                + String.join("\n  ", history.subList(from, history.size())));
        }

        private void hit(String path) {
            coverage.merge(path, 1, Integer::sum);
        }

        private void note(String operation) {
            history.add(step + ": " + operation);
        }

        private <T> T pick(List<T> items) {
            return items.get(rnd.nextInt(items.size()));
        }

        private int shard(String ident) {
            return Objects.requireNonNull(shardOf.get(ident));
        }
    }

    @FunctionalInterface
    private interface RowMapper<T> {
        T map(ResultSet rs) throws SQLException;
    }

    private static <T> List<T> rows(PreparedStatement ps, RowMapper<T> mapper) throws SQLException {
        List<T> out = new ArrayList<>();
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                out.add(mapper.map(rs));
            }
        }
        return out;
    }

    private static @Nullable Long nullableLong(ResultSet rs, int index) throws SQLException {
        long v = rs.getLong(index);
        return rs.wasNull() ? null : v;
    }
}
