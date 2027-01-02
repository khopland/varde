package io.github.khopland.varde.engine;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import javax.sql.DataSource;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.QueueState;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/**
 * Seeded random-sequence test of the Java + plain-SQL state machine against a small in-memory reference model.
 *
 * <p>Each step runs one operation (push in every insertion mode, claim, complete, fail, later, filter,
 * wait for a signal, signal, cancel, cancel-pending, revive, discard, run-now, reschedule, reprioritize, replay, the bulk
 * {@code TaskSelector} variants of the admin actions, housekeeping, node loss, pause/resume, and fenced
 * probes with stale claim tokens) against embedded Postgres, then compares every row of {@code run_queue},
 * {@code task_outcome}, and node liveness with the model.
 *
 * <p>FIFO claims are predicted exactly. Which keys a SINGULAR or FAIR claim serves depends on its cursor, so the model
 * checks the rules any correct one obeys (see {@code checkSingularClaim} and {@code checkFairClaim}) and then applies
 * it; every row's {@code lane_key} and {@code lane_slot} is still compared exactly, which covers each path that
 * requeues or re-inserts a task.
 */
class SqlStateMachineRandomTest {

    private static final long MINUTE = 60_000L;
    private static final long LEASE_MS = 365L * 24 * 60 * MINUTE;
    private static final List<String> IDENTS = List.of("k1", "k2", "k3");
    private static final List<String> SIGNALS = List.of("paid", "sent");
    private static final List<String> DEDUPS = List.of("d1");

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
        int succeededRetentionDays,
        @Nullable String onDeadLetter
    ) {
        TopicConf(String name, Ordering ordering, LaneBlocking laneBlocking, boolean replaceable, long initialMs,
                  double multiplier, long maxMs, int attempts, @Nullable Long budgetMs) {
            this(name, ordering, laneBlocking, replaceable, initialMs, multiplier, maxMs, attempts, budgetMs, null, 7, null);
        }

        TopicConf(String name, Ordering ordering, LaneBlocking laneBlocking, boolean replaceable, long initialMs,
                  double multiplier, long maxMs, int attempts, @Nullable Long budgetMs, int succeededRetentionDays) {
            this(name, ordering, laneBlocking, replaceable, initialMs, multiplier, maxMs, attempts, budgetMs, null, succeededRetentionDays, null);
        }

        TopicConf onDeadLetter(String topic) {
            return new TopicConf(name, ordering, laneBlocking, replaceable, initialMs, multiplier, maxMs, attempts, budgetMs, maxPerKey,
                succeededRetentionDays, topic);
        }

        boolean fair() {
            return ordering == Ordering.FAIR;
        }

        /** Claimed key by key. */
        boolean keyed() {
            return ordering != Ordering.FIFO;
        }

        TopicOptions toOptions() {
            RetryPolicy rp = RetryPolicy.builder()
                .initialDelay(Duration.ofMillis(initialMs))
                .multiplier(multiplier)
                .maxDelay(Duration.ofMillis(maxMs))
                .jitter(0.0)
                .maxAttempts(attempts)
                .budget(budgetMs != null ? Duration.ofMillis(budgetMs) : null)
                .build();
            return TopicOptions.builder()
                .ordering(ordering)
                .laneBlocking(laneBlocking)
                .maxConcurrencyPerKey(maxPerKey)
                .retryPolicy(rp)
                .succeededRetentionDays(succeededRetentionDays)
                .replaceable(replaceable)
                .onDeadLetter(onDeadLetter != null ? TopicRef.keyOnly(onDeadLetter) : null)
                .settingsVersion(0)
                .build();
        }

        TopicConf withOrdering(Ordering other) {
            return new TopicConf(name, other, laneBlocking, replaceable, initialMs, multiplier, maxMs, attempts, budgetMs,
                other == Ordering.FAIR ? maxPerKey : null, succeededRetentionDays, onDeadLetter);
        }
    }

    /** The topic whose ordering changes along the way. */
    private static final String SWITCHING = "rnd-switch";

    private static final List<TopicConf> TOPICS = List.of(
        new TopicConf("rnd-fifo", Ordering.FIFO, LaneBlocking.NONE, false, MINUTE, 2.0, 4 * MINUTE, 5, 2 * MINUTE, 0),
        new TopicConf("rnd-budget", Ordering.FIFO, LaneBlocking.NONE, true, MINUTE, 2.0, 4 * MINUTE, 6, MINUTE, 7).onDeadLetter("rnd-fair"),
        new TopicConf("rnd-sing-a", Ordering.SINGULAR, LaneBlocking.ON_DEAD_LETTER, true, MINUTE, 2.0, 4 * MINUTE, 3, MINUTE, 7)
            .onDeadLetter("rnd-sing"),
        new TopicConf("rnd-sing-b", Ordering.SINGULAR, LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED, true, MINUTE, 2.0, 4 * MINUTE, 2, null, 7),
        new TopicConf("rnd-sing", Ordering.SINGULAR, LaneBlocking.NONE, false, 2 * MINUTE, 1.0, 2 * MINUTE, 2, null, 0),
        new TopicConf("rnd-fair", Ordering.FAIR, LaneBlocking.NONE, true, MINUTE, 2.0, 4 * MINUTE, 3, MINUTE, 1, 7, null),
        new TopicConf("rnd-fair-open", Ordering.FAIR, LaneBlocking.NONE, false, MINUTE, 1.0, MINUTE, 2, 2 * MINUTE, null, 0, "rnd-fair"),
        new TopicConf(SWITCHING, Ordering.FIFO, LaneBlocking.NONE, false, MINUTE, 2.0, 4 * MINUTE, 3, 2 * MINUTE, 7).onDeadLetter("rnd-budget")
    );

    /** The fairness key a push may name in place of its identifier; it puts several identifiers in one line. */
    private static final String SHARED_KEY = "g";

    /** Paths every CI run must reach, so a change to the generator cannot quietly stop testing them. */
    private static final List<String> REQUIRED_COVERAGE = List.of(
        "push.append", "push.coalesce-merge", "push.coalesce-custom-merge", "push.debounce-merge", "push.debounce-capped", "push.debounce-ready",
        "push.dedup-hit", "push.dedup-window-hit", "push.delayed",
        "push.replace", "push.replace-dead", "push.replace-waiting",
        "claim.task", "claim.paused", "claim.dead-node",
        "claim.singular-blocked", "claim.lane-blocked-dead", "claim.lane-blocked-suspended",
        "fence.refused", "fence.other-task", "fence.other-node", "complete", "fail.retry", "fail.dead", "fail.dead-follow-up", "fail.budget", "fail.cancel-honoured",
        "later", "wait", "wait.signalled-before", "wait.unread", "wait.again", "wait.timed-out", "signal.wakes", "signal.kept", "signal.too-late",
        "signal.revived", "push.coalesce-keeps-signals", "save-once", "save-once.revived", "suspend", "resume-suspended", "filter", "cancel.active", "cancel.queued", "cancel.request", "cancel.pending",
        "revive", "discard", "run-now", "replay",
        "reschedule.scheduled", "reschedule.ready", "reprioritize", "reprioritize.singular-skipped",
        "bulk.cancel", "bulk.cancel-request", "bulk.run-now", "bulk.revive", "bulk.discard",
        "housekeep.promoted", "housekeep.expired", "housekeep.requeued", "housekeep.node-stopped",
        "unregister.requeued", "complete-and-claim.ok", "complete-and-claim.fenced", "switch-ordering",
        "push.fairness-key", "claim.fair", "claim.fair-at-limit", "claim.fair-same-key", "claim.singular", "claim.singular-empty");

    private static final Map<String, Integer> COVERAGE = new TreeMap<>();

    @TestFactory
    Stream<DynamicTest> randomOperationSequencesMatchTheReferenceModel() {
        int steps = Integer.getInteger("varde.random.steps", 400);
        boolean defaultSeeds = System.getProperty("varde.random.seeds") == null;
        synchronized (COVERAGE) {
            COVERAGE.clear();
        }
        // Each seed has a database of its own and waits for it most of the time, so several run at once
        ExecutorService seedRuns = Executors.newFixedThreadPool(2 * Runtime.getRuntime().availableProcessors());
        Stream<DynamicTest> runs = seeds().stream()
            .map(seed -> Map.entry(seed, seedRuns.submit(() -> {
                run(seed, steps);
                return seed;
            })))
            .toList().stream()
            .map(result -> DynamicTest.dynamicTest("seed " + result.getKey(), () -> {
                try {
                    result.getValue().get();
                } catch (ExecutionException e) {
                    throw e.getCause();
                }
            }));
        seedRuns.shutdown();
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
            try (run.engine) {
                run.execute();
            }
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
        boolean coalescable;
        final @Nullable String dedup;
        final long createdAt;
        @Nullable Long dedupUntil;
        int leaseRequeues;
        boolean cancelRequested;
        long runAt;
        @Nullable Long expiresAt;
        @Nullable Long firstFailedAt;
        /** The fairness key the task's system metadata names, if any. */
        @Nullable String fairnessKey;
        /** What the steps of {@code task.once} gave. */
        @Nullable String once;
        /** The signal it waits for. */
        @Nullable String waitsFor;
        /** The signals it has got, by name. An empty one timed out. */
        TreeMap<String, String> signals = new TreeMap<>();
        /** The mark of the signal that made it ready, and whether that was because the attempt had not read it. */
        @Nullable String wokenBy;
        /** Those it had when it was claimed. */
        Map<String, String> seen = Map.of();
        /** Single-byte payload tracked for coalescing merge verification. */
        byte payloadByte;

        Row(long id, int topic, String ident, boolean coalescable, @Nullable String dedup, long createdAt) {
            this.id = id;
            this.topic = topic;
            this.ident = ident;
            this.coalescable = coalescable;
            this.dedup = dedup;
            this.createdAt = createdAt;
        }
    }

    private record Dead(long id, int topic, String ident, int claims, int failures, @Nullable String fairnessKey,
                        @Nullable String once, TreeMap<String, String> signals) {}

    private record Outcome(int code, int topic, String ident, @Nullable String fairnessKey) {}

    /** A finished task whose dedup key is still taken. */
    private record Window(int topic, String key, long taskId, long until) {}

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
        private final List<TopicConf> topics = new ArrayList<>(TOPICS);
        private final List<Window> windows = new ArrayList<>();
        private int switches;
        private final TreeMap<Long, Row> queue = new TreeMap<>();
        private final TreeMap<Long, Dead> dead = new TreeMap<>();
        private final TreeMap<Long, Outcome> outcomes = new TreeMap<>();
        private final TreeMap<Long, NodeState> nodes = new TreeMap<>();
        private final List<Long> workers = new ArrayList<>();
        private final Map<String, Integer> coverage = new TreeMap<>();
        private final Connection conn;
        private Duration currentOffset = Duration.ZERO;
        private final VardeEngine engine;
        private final VardeAdmin admin;
        private Instant baseInstant = Instant.EPOCH;
        private long now;
        private long maxKnownId;
        private int step;

        Run(long seed, int steps, Connection conn) {
            this.seed = seed;
            this.steps = steps;
            this.rnd = new Random(seed);
            this.conn = conn;
            this.engine = (VardeEngine) Varde.builder(new SharedConnection(conn).dataSource()).migrateSchema(false)
                .producerOnly().listenNotifications(false).clockOffsetSupplier(() -> currentOffset).build();
            this.admin = engine.admin();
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
                    topicIds[i] = engine.topicStore.ensure(c, t.name(), t.toOptions());
                }
                return null;
            });
            workers.add(registerNode());
            workers.add(registerNode());
        }

        private void randomOperation() throws SQLException {
            int roll = rnd.nextInt(129);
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
            } else if (roll < 116) {
                bulkDead();
            } else if (roll < 117) {
                switchOrdering();
            } else if (roll < 118) {
                purge();
            } else if (roll < 121) {
                saveOnce();
            } else if (roll < 124) {
                waitFor();
            } else {
                signal();
            }
        }

        /** A selector, or null for a task id. */
        private record QueueTarget(@Nullable TaskSelector selector, long id, List<Row> rows, String desc) {}

        /** Per-id or bulk target over run_queue; returns the model rows the target would select. */

        private QueueTarget queueTarget(java.util.function.Predicate<Row> eligible) {
            if (rnd.nextBoolean()) {
                long id = pickTaskId();
                Row row = queue.get(id);
                List<Row> rows = row != null && eligible.test(row) ? List.of(row) : List.of();
                return new QueueTarget(null, id, rows, "ids=" + id);
            }
            int t = rnd.nextInt(topics.size());
            String ident = rnd.nextBoolean() ? pick(IDENTS) : null;
            QueueState state = switch (rnd.nextInt(4)) {
                case 0 -> QueueState.READY;
                case 1 -> QueueState.SCHEDULED;
                case 2 -> QueueState.ACTIVE;
                default -> null;
            };
            int limit = 1 + rnd.nextInt(3);
            TaskSelector sel = TaskSelector.builder(topics.get(t).name())
                .identifier(ident).state(state).limit(limit).build();
            List<Row> rows = queue.values().stream()
                .filter(r -> r.topic == t && (ident == null || r.ident.equals(ident))
                    && (state == null || r.state == Codes.of(state)) && eligible.test(r))
                .limit(limit)
                .toList();
            return new QueueTarget(sel, 0L, rows,
                "sel(%s ident=%s state=%s limit=%d)".formatted(topics.get(t).name(), ident, state, limit));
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
            int got = op(_ -> (qt.selector() != null ? admin.tasks(qt.selector()) : admin.tasks(qt.id())).reschedule(runAt));
            int newState = future ? 2 : 0;
            for (Row r : qt.rows()) {
                r.waitsFor = future ? r.waitsFor : null;
                r.state = newState;
                r.runAt = future ? target : now;
                hit(newState == 2 ? "reschedule.scheduled" : "reschedule.ready");
            }
            expect("reschedule count", qt.rows().size(), got);
        }

        private void reprioritize() throws SQLException {
            int priority = rnd.nextInt(3);
            for (Row r : queue.values()) {
                if (topics.get(r.topic).ordering() == Ordering.SINGULAR && (r.state == 0 || r.state == 2)
                    && r.priority != priority) {
                    hit("reprioritize.singular-skipped");
                    break;
                }
            }
            QueueTarget qt = queueTarget(r -> (r.state == 0 || r.state == 2) && r.priority != priority
                && topics.get(r.topic).ordering() != Ordering.SINGULAR);
            note("reprioritize %s priority=%d".formatted(qt.desc(), priority));
            if (qt.selector() != null && topics.stream().anyMatch(
                    t -> t.name().equals(qt.selector().topic()) && t.ordering() == Ordering.SINGULAR)) {
                try {
                    op(_ -> admin.tasks(qt.selector()).reprioritize(priority));
                } catch (IllegalArgumentException e) {
                    return;
                }
                fail("a selector on a SINGULAR topic must be refused");
            }
            int got = op(_ -> qt.selector() != null ? admin.tasks(qt.selector()).reprioritize(priority)
                : admin.tasks(qt.id()).reprioritize(priority));
            for (Row r : qt.rows()) {
                r.priority = priority;
                hit("reprioritize");
            }
            expect("reprioritize count", qt.rows().size(), got);
        }

        private void bulkQueue() throws SQLException {
            int t = rnd.nextInt(topics.size());
            String ident = rnd.nextBoolean() ? pick(IDENTS) : null;
            int limit = 1 + rnd.nextInt(3);
            boolean cancel = rnd.nextBoolean();
            TaskSelector sel = TaskSelector.builder(topics.get(t).name())
                .identifier(ident).limit(limit).build();
            note("bulk %s %s ident=%s limit=%d".formatted(cancel ? "cancel" : "runNow", topics.get(t).name(), ident, limit));
            int got = op(_ -> cancel ? admin.tasks(sel).cancel() : admin.tasks(sel).runNow());
            List<Row> rows = queue.values().stream()
                .filter(r -> r.topic == t && (ident == null || r.ident.equals(ident)))
                .filter(r -> cancel ? !(r.state == 1 && r.cancelRequested) : r.state == 2)
                .limit(limit)
                .toList();
            for (Row r : rows) {
                if (!cancel) {
                    r.waitsFor = null;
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
            Dead chosen = !dead.isEmpty() && rnd.nextBoolean() ? pick(List.copyOf(dead.values())) : null;
            int t = chosen != null ? chosen.topic() : rnd.nextInt(topics.size());
            String ident = rnd.nextBoolean() ? (chosen != null ? chosen.ident() : pick(IDENTS)) : null;
            int limit = 1 + rnd.nextInt(3);
            boolean revive = rnd.nextInt(3) != 0;
            TaskSelector sel = TaskSelector.builder(topics.get(t).name())
                .identifier(ident).limit(limit).build();
            note("bulk %s %s ident=%s limit=%d".formatted(revive ? "revive" : "discard", topics.get(t).name(), ident, limit));
            List<Long> newIds = new ArrayList<>();
            int got = op(c -> {
                int n = revive ? admin.tasks(sel).revive() : admin.tasks(sel).discard();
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
            int t = rnd.nextInt(topics.size());
            TopicConf conf = topics.get(t);
            String ident = pick(IDENTS);
            int kind = rnd.nextInt(14);
            Insertion insertion;
            String dedup = null;
            boolean debounce = false;
            if (kind == 9) {
                insertion = Insertion.APPEND;
                dedup = pick(DEDUPS);
            } else if (kind == 6 || kind == 7) {
                insertion = Insertion.COALESCE;
            } else if (kind == 8 || kind >= 12) {
                insertion = Insertion.COALESCE;
                debounce = true;
            } else if (kind == 10 && conf.replaceable()) {
                insertion = Insertion.REPLACE;
            } else if (kind == 11 && conf.replaceable()) {
                insertion = Insertion.REPLACE_WAITING;
            } else {
                insertion = Insertion.APPEND;
            }
            if (insertion == Insertion.REPLACE && rnd.nextBoolean()) { // chance alone seldom hits a dead letter
                List<Dead> replaced = dead.values().stream().filter(d -> topics.get(d.topic()).replaceable()).toList();
                if (!replaced.isEmpty()) {
                    Dead target = pick(replaced);
                    t = target.topic();
                    ident = target.ident();
                }
            }
            push(t, ident, insertion, dedup, debounce);
        }

        private void push(int t, String ident, Insertion pushInsertion, @Nullable String pushDedup, boolean debounce) throws SQLException {
            TopicConf conf = topics.get(t);
            Long window = pushDedup != null && rnd.nextBoolean() ? pick(List.of(5 * MINUTE, 60 * MINUTE)) : null;
            boolean coalesce = pushInsertion == Insertion.COALESCE;
            int priority = rnd.nextInt(4) == 0 ? 1 : 0;
            String fairnessKey = rnd.nextInt(4) == 0 ? SHARED_KEY : null;
            String systemMeta = fairnessKey != null ? "{\"fairness_key\": \"" + fairnessKey + "\"}" : "{}";
            long delay;
            @Nullable Long maxWait = null;
            if (debounce) {
                delay = rnd.nextBoolean() ? MINUTE : 2 * MINUTE;
                maxWait = delay + rnd.nextInt(3) * MINUTE;
            } else {
                delay = switch (rnd.nextInt(5)) {
                    case 3 -> MINUTE;
                    case 4 -> 3 * MINUTE;
                    default -> 0L;
                };
            }
            Long ttl = switch (rnd.nextInt(8)) {
                case 0 -> 3 * MINUTE;
                case 1 -> 10 * MINUTE;
                default -> null;
            };
            String mode = pushDedup != null ? "dedup:" + pushDedup + "/" + window
                : debounce ? "debounce:" + delay + "/" + maxWait
                : pushInsertion.name().toLowerCase(java.util.Locale.ROOT);
            note("push %s %s %s prio=%d delay=%d ttl=%s key=%s".formatted(
                conf.name(), ident, mode, priority, delay, ttl, fairnessKey));

            // Producers send delays; a task's own time comes along as an instant
            boolean asInstant = !debounce && delay > 0 && rnd.nextBoolean();
            boolean customMerge = coalesce && rnd.nextBoolean();
            byte incomingByte = (byte) (1 + rnd.nextInt(5));
            EncodedPush.PayloadMerger merger = !customMerge ? null : (existingBytes, _) -> {
                byte prev = existingBytes != null && existingBytes.length > 0 ? existingBytes[0] : 0;
                return new byte[] { (byte) (prev + incomingByte) };
            };
            EncodedPush encoded = new EncodedPush(ident, "bin", new byte[] { incomingByte }, null, systemMeta, pushInsertion,
                (short) priority, pushDedup, micros(window), asInstant ? baseInstant.plusMillis(now + delay) : null,
                delay > 0 && !asInstant ? micros(delay) : null, micros(maxWait), micros(ttl), null, null, false, null, null, false, merger);
            PushResult result = op(c -> engine.tasks.push(c, topicIds[t], List.of(encoded), true, new ArrayList<>())).getFirst();
            long id = result.taskId();

            long runAt = now + delay;
            Long expiresAt = ttl != null ? now + ttl : null;
            if (pushDedup != null) {
                Row existing = queue.values().stream()
                    .filter(r -> r.topic == t && pushDedup.equals(r.dedup)).findFirst().orElse(null);
                if (existing != null) {
                    expect("dedup returns the queued task", existing.id + " DEDUPLICATED", id + " " + result.status());
                    hit("push.dedup-hit");
                    return;
                }
                Window open = window == null ? null : windows.stream()
                    .filter(w -> w.topic() == t && w.key().equals(pushDedup) && w.until() > now)
                    .max(Comparator.comparingLong(Window::until)).orElse(null);
                if (open != null) {
                    expect("dedup returns the task that opened the window", open.taskId() + " DEDUPLICATED", id + " " + result.status());
                    hit("push.dedup-window-hit");
                    return;
                }
            } else if (debounce) {
                Row existing = queue.values().stream()
                    .filter(r -> r.topic == t && r.ident.equals(ident) && r.coalescable && r.state != 3)
                    .findFirst().orElse(null);
                if (existing != null) {
                    expect("debounce returns the queued task", existing.id + " COALESCED", id + " " + result.status());
                    existing.priority = Math.max(existing.priority, priority);
                    long uncapped = Math.max(existing.runAt, runAt);
                    long cap = existing.createdAt + Objects.requireNonNull(maxWait);
                    existing.runAt = Math.min(cap, uncapped);
                    existing.state = existing.runAt > now ? 2 : 0;
                    existing.expiresAt = expiresAt;
                    existing.fairnessKey = fairnessKey;
                    existing.once = null;
                    existing.wokenBy = null;
                    existing.payloadByte = customMerge ? (byte) (existing.payloadByte + incomingByte) : incomingByte;
                    if (customMerge) {
                        verifyPayloadByte(existing.id, existing.payloadByte);
                        hit("push.coalesce-custom-merge");
                    }
                    if (!existing.signals.isEmpty()) {
                        hit("push.coalesce-keeps-signals");
                    }
                    if (cap < uncapped) {
                        hit("push.debounce-capped");
                    }
                    if (existing.state == 0) {
                        hit("push.debounce-ready");
                    }
                    hit("push.debounce-merge");
                    return;
                }
            } else if (coalesce) {
                Row existing = queue.values().stream()
                    .filter(r -> r.topic == t && r.ident.equals(ident) && r.coalescable && r.state != 3)
                    .findFirst().orElse(null);
                if (existing != null) {
                    expect("coalesce returns the queued task", existing.id + " COALESCED", id + " " + result.status());
                    existing.priority = Math.max(existing.priority, priority);
                    existing.runAt = Math.min(existing.runAt, runAt);
                    existing.state = existing.runAt <= now ? 0 : 2;
                    existing.expiresAt = expiresAt;
                    existing.fairnessKey = fairnessKey;
                    existing.once = null;
                    existing.wokenBy = null;
                    existing.payloadByte = customMerge ? (byte) (existing.payloadByte + incomingByte) : incomingByte;
                    if (customMerge) {
                        verifyPayloadByte(existing.id, existing.payloadByte);
                        hit("push.coalesce-custom-merge");
                    }
                    if (!existing.signals.isEmpty()) {
                        hit("push.coalesce-keeps-signals");
                    }
                    hit("push.coalesce-merge");
                    return;
                }
            } else if (pushInsertion == Insertion.REPLACE) {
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
            } else if (pushInsertion == Insertion.REPLACE_WAITING) {
                List<Row> cleared = queue.values().stream()
                    .filter(r -> r.topic == t && r.ident.equals(ident) && (r.state == 0 || r.state == 2))
                    .toList();
                for (Row r : cleared) {
                    finish(r, 2);
                }
                hit("push.replace-waiting");
            }
            expect("push status", PushResult.Status.ENQUEUED, result.status());
            expectNewId(id);
            Row row = new Row(id, t, ident, coalesce, pushDedup, now);
            row.dedupUntil = window != null ? now + window : null;
            row.priority = priority;
            row.runAt = runAt;
            row.state = runAt <= now ? 0 : 2;
            row.payloadByte = incomingByte;
            row.expiresAt = expiresAt;
            row.fairnessKey = fairnessKey;
            queue.put(id, row);
            hit(row.state == 2 ? "push.delayed" : "push.append");
            if (fairnessKey != null && conf.fair()) {
                hit("push.fairness-key");
            }
        }

        private void claim() throws SQLException {
            int t = rnd.nextInt(topics.size());
            long node = pickClaimingNode();
            int limit = 1 + rnd.nextInt(3);
            TaskStore.Claim claim = claimOf(t, node, limit, pickCursor(t));
            note("claim %s node=%d limit=%d cursor=%s after=%d".formatted(topics.get(t).name(), node, limit, claim.cursor(), claim.after()));
            applyClaim(t, claim, commit(List.of(), claim));
        }

        /** Where a claim starts: at the front, after a key, or on FIFO after a task's place in line. */
        private String pickCursor(int t) {
            boolean front = rnd.nextInt(3) != 0;
            if (topics.get(t).ordering() != Ordering.FIFO) {
                return front ? "" : pick(IDENTS);
            }
            List<Row> all = queue.values().stream().filter(r -> r.topic == t).toList();
            return Long.toString(front || all.isEmpty() ? Long.MIN_VALUE : place(pick(all)));
        }

        private static long place(Row r) {
            return r.id - ((long) r.priority << 47);
        }

        private TaskStore.Claim claimOf(int t, long node, int limit, String cursor) {
            TopicConf topic = topics.get(t);
            TaskStore.Claim claim = new TaskStore.Claim(topicIds[t], Codes.of(topic.ordering()), topic.laneBlocking() != LaneBlocking.NONE,
                node, limit, cursor);
            List<Row> ready = ready(t).toList();
            if (!topic.keyed() || ready.isEmpty() || rnd.nextInt(3) != 0) {
                return claim;
            }
            hit("claim.after");
            return claim.from(cursor, pick(ready).id - rnd.nextInt(2), null);
        }

        private TaskStore.Committed commit(List<TaskStore.Decided> decisions, TaskStore.@Nullable Claim claim) throws SQLException {
            return op(c -> engine.tasks.commit(c, decisions, claim, true));
        }

        /** Commits one decision; returns "outcome runAt" of what became of the task, or null if it was fenced. */
        private @Nullable String decide(Token tok, int kind, @Nullable String detail, @Nullable Long delayMs) throws SQLException {
            TaskStore.Settled settled = commit(List.of(new TaskStore.Decided(
                held(tok), kind, detail, micros(delayMs))), null).settled().get(tok.id());
            return resultOf(settled);
        }

        private @Nullable String resultOf(TaskStore.@Nullable Settled settled) {
            return settled == null ? null : settled.outcome() + " "
                + (settled.outcome() == 0 && settled.runAt() != null ? Duration.between(baseInstant, settled.runAt()).toMillis() : null);
        }

        private TaskStore.Held held(Token tok) {
            return new TaskStore.Held(tok.id(), tok.node(), tok.claims(), baseInstant.plusMillis(tok.createdAt()));
        }

        private static @Nullable Long micros(@Nullable Long millis) {
            return millis == null ? null : Long.valueOf(millis * 1_000L);
        }

        private void complete() throws SQLException {
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            note("complete " + tok);
            Row row = matching(tok);
            Row queued = queue.get(tok.id()); // also one that the token does not match, so that both statements get to refuse it
            boolean lean = queued != null && queued.dedupUntil == null && topics.get(queued.topic).succeededRetentionDays() == 0;
            Set<Long> got = commit(List.of(new TaskStore.Decided(held(tok), (short) 1, null, null, null, lean)), null)
                .settled().keySet();
            if (row != null) {
                finish(row, 1);
                hit("complete");
            }
            expect("completed", row != null ? Set.of(tok.id()) : Set.of(), got);
        }

        private void failTask() throws SQLException {
            // Often one that has failed before, as few others run out of attempts or budget
            List<Row> failedBefore = queue.values().stream().filter(r -> r.state == 1 && r.failures > 0).toList();
            Token tok = failedBefore.isEmpty() || rnd.nextInt(3) == 0 ? activeToken() : token(pick(failedBefore));
            if (tok == null) {
                return;
            }
            int kind = pick(List.of(0, 0, -1, TaskStore.DEAD));
            Long retryMs = kind == TaskStore.DEAD ? null : switch (rnd.nextInt(10)) {
                case 7 -> 0L;
                case 8, 9 -> 2 * MINUTE;
                default -> null;
            };
            note("fail %s kind=%d retryMs=%s".formatted(tok, kind, retryMs));
            String got = decide(tok, kind, "err", retryMs);

            String expected = null;
            Row row = matching(tok);
            if (row != null) {
                TopicConf conf = topics.get(row.topic);
                if (row.cancelRequested && kind != TaskStore.DEAD) {
                    finish(row, 2);
                    expected = "2 null";
                    hit("fail.cancel-honoured");
                } else {
                    boolean counted = kind != -1;
                    int newFailures = counted ? row.failures + 1 : row.failures;
                    Long firstFail = counted && row.firstFailedAt == null ? Long.valueOf(now) : row.firstFailedAt;
                    Long budget = conf.budgetMs();
                    boolean overBudget = budget != null && firstFail != null && now - firstFail >= budget;
                    if (kind == TaskStore.DEAD || (counted && (newFailures >= conf.attempts() || overBudget))) {
                        hit(kind == 0 && newFailures < conf.attempts() ? "fail.budget" : "fail.dead");
                        kill(row, newFailures);
                        expected = "6 null";
                    } else {
                        double backoff = Math.min(conf.maxMs(),
                            conf.initialMs() * Math.pow(Math.max(1.0, conf.multiplier()), Math.max(0, newFailures - 1)));
                        row.failures = newFailures;
                        row.firstFailedAt = firstFail;
                        putBack(row, now + (retryMs != null ? retryMs : (long) backoff));
                        expected = "0 " + row.runAt;
                        hit("fail.retry");
                    }
                }
            }
            expect("fail result", expected, got);
        }

        private void putBack(Row row, long runAt) {
            row.state = runAt <= now ? 0 : 2;
            row.node = null;
            row.runAt = runAt;
        }

        private void kill(Row row, int failures) throws SQLException {
            queue.remove(row.id);
            openWindow(row);
            dead.put(row.id, new Dead(row.id, row.topic, row.ident, row.claims, failures, row.fairnessKey, row.once, row.signals));
            String followUp = topics.get(row.topic).onDeadLetter();
            if (followUp == null) {
                return;
            }
            // Dead letters of one statement get their follow-ups in the order of their ids, in which the model kills them too
            List<Long> pushed;
            try (PreparedStatement ps = conn.prepareStatement("SELECT min(task_id) FROM varde.run_queue WHERE parent_id = ?")) {
                ps.setLong(1, row.id);
                pushed = rows(ps, rs -> rs.getLong(1));
            }
            expectNewId(pushed.getFirst());
            Row task = new Row(pushed.getFirst(), IntStream.range(0, topics.size()).filter(t -> topics.get(t).name().equals(followUp))
                .findFirst().orElseThrow(), row.ident, false, null, now);
            task.fairnessKey = row.fairnessKey;
            task.runAt = now;
            queue.put(task.id, task);
            hit("fail.dead-follow-up");
        }

        private void later() throws SQLException {
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            long delay = rnd.nextBoolean() ? 0 : 2 * MINUTE;
            note("later %s delay=%d".formatted(tok, delay));
            String got = decide(tok, -2, null, delay);
            Row row = matching(tok);
            String expected = null;
            if (row != null) {
                if (row.cancelRequested) {
                    finish(row, 2);
                    expected = "2 null";
                } else {
                    putBack(row, now + delay);
                    expected = "0 " + row.runAt;
                }
                hit("later");
            }
            expect("later result", expected, got);
        }

        private void waitFor() throws SQLException {
            // Bias toward active tasks that received a signal since claim, so wait.signalled-before is reliably exercised
            List<Row> signalled = queue.values().stream()
                .filter(r -> r.state == 1 && r.signals.entrySet().stream()
                    .anyMatch(e -> !e.getValue().equals(r.seen.get(e.getKey()))))
                .toList();
            Token tok = !signalled.isEmpty() && rnd.nextBoolean() ? token(pick(signalled)) : activeToken();
            if (tok == null) {
                return;
            }
            Row row = matching(tok);
            List<String> fresh = row == null ? List.of() : row.signals.entrySet().stream()
                .filter(e -> !e.getValue().equals(row.seen.get(e.getKey())))
                .map(Map.Entry::getKey)
                .toList();
            String signal = !fresh.isEmpty() && rnd.nextBoolean() ? pick(fresh) : pick(SIGNALS);
            long timeout = pick(List.of(MINUTE, 5 * MINUTE));
            String seen = row != null ? row.seen.get(signal) : null;
            if (seen != null && !seen.isEmpty() && rnd.nextInt(3) == 0) { // the handler has not looked
                seen = Signals.UNREAD + Signals.mark(seen);
            }
            note("waitFor %s %s timeout=%d seen=%s".formatted(tok, signal, timeout, seen));
            TaskStore.Settled settled = commit(List.of(new TaskStore.Decided(held(tok), (short) -6, signal, seen, micros(timeout), false)),
                null).settled().get(tok.id());
            String expected = null;
            if (row != null) {
                String got = row.signals.get(signal);
                if (row.cancelRequested) {
                    finish(row, 2);
                    expected = "2 null";
                } else if (got != null && !got.equals(seen)) {
                    putBack(row, now);
                    expected = "0 " + now;
                    row.wokenBy = Signals.mark(got);
                    if ((Signals.UNREAD + row.wokenBy).equals(seen)) {
                        row.wokenBy = seen;
                        hit("wait.unread");
                    }
                    hit("wait.signalled-before");
                } else {
                    if (row.signals.remove(signal) != null) {
                        hit("wait.again");
                    }
                    putBack(row, now + timeout);
                    row.waitsFor = signal;
                    expected = "0 " + row.runAt;
                    hit("wait");
                }
            }
            expect("wait result", expected, resultOf(settled));
        }

        private void signal() throws SQLException {
            List<Row> waiting = queue.values().stream().filter(r -> r.waitsFor != null && topics.get(r.topic).replaceable()).toList();
            List<Row> activeOrTimedOut = queue.values().stream()
                .filter(r -> topics.get(r.topic).replaceable() && (r.state == 1 || r.signals.containsValue("")))
                .toList();
            Row target;
            if (!waiting.isEmpty() && rnd.nextInt(3) != 0) {
                target = pick(waiting);
            } else if (!activeOrTimedOut.isEmpty() && rnd.nextBoolean()) {
                target = pick(activeOrTimedOut);
            } else {
                target = null;
            }
            List<Integer> replaceable = IntStream.range(0, topics.size()).filter(i -> topics.get(i).replaceable()).boxed().toList();
            int t = target != null ? target.topic : pick(replaceable);
            String ident = target != null ? target.ident : pick(IDENTS);
            String signal;
            if (target != null && target.waitsFor != null && rnd.nextInt(3) != 0) {
                signal = target.waitsFor;
            } else if (target != null && target.signals.containsValue("") && rnd.nextBoolean()) {
                signal = pick(target.signals.entrySet().stream().filter(e -> "".equals(e.getValue())).map(Map.Entry::getKey).toList());
            } else {
                signal = pick(SIGNALS);
            }
            String value = step + " text eA==";
            note("signal %s %s %s".formatted(topics.get(t).name(), ident, signal));
            int got = op(c -> engine.tasks.signal(c, topicIds[t], ident, signal, value)).tasks();
            int expected = 0;
            for (Row r : queue.values()) {
                if (r.topic != t || !r.ident.equals(ident)) {
                    continue;
                }
                if ("".equals(r.signals.get(signal))) {
                    hit("signal.too-late");
                    continue;
                }
                expected++;
                r.signals.put(signal, value);
                if (signal.equals(r.waitsFor)) {
                    r.waitsFor = null;
                    r.wokenBy = Signals.mark(value);
                    r.state = 0;
                    r.runAt = now;
                    hit("signal.wakes");
                } else {
                    hit("signal.kept");
                }
            }
            expect("tasks that got the signal", expected, got);
        }

        private void saveOnce() throws SQLException {
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            String results = "{\"step\": \"" + rnd.nextInt(1000) + "\"}";
            note("saveOnce %s %s".formatted(tok, results));
            boolean got = op(c -> engine.tasks.saveOnce(c, held(tok), results));
            Row row = matching(tok);
            if (row != null) {
                row.once = results;
                row.leaseRequeues = 0;
                hit("save-once");
            }
            expect("result of a step saved", row != null, got);
        }

        private void suspendOrResume() throws SQLException {
            List<Row> suspended = queue.values().stream().filter(r -> r.state == 3).toList();
            if (!suspended.isEmpty() && rnd.nextBoolean()) {
                Row target = suspended.get(rnd.nextInt(suspended.size()));
                note("resumeSuspended #" + target.id);
                int got = op(_ -> admin.tasks(target.id).resume());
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
            String got = decide(tok, -3, "hold", 0L);
            Row row = matching(tok);
            String expected = null;
            if (row != null) {
                if (row.cancelRequested) {
                    finish(row, 2);
                    expected = "2 null";
                } else {
                    putBack(row, now);
                    row.state = 3;
                    expected = "0 " + now;
                }
                hit("suspend");
            }
            expect("suspend result", expected, got);
        }

        private void filterOrCancelActive() throws SQLException {
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            boolean filter = rnd.nextBoolean();
            note((filter ? "filter " : "cancelActive ") + tok);
            String got = decide(tok, filter ? 5 : 2, filter ? "skip" : null, null);
            Row row = matching(tok);
            if (row != null) {
                finish(row, filter ? 5 : 2);
                hit(filter ? "filter" : "cancel.active");
            }
            expect("filter/cancel result", row != null ? (filter ? "5 null" : "2 null") : null, got);
        }

        private void adminCancel() throws SQLException {
            List<Row> active = queue.values().stream().filter(r -> r.state == 1).toList();
            long id = !active.isEmpty() && rnd.nextBoolean()
                ? active.get(rnd.nextInt(active.size())).id
                : pickTaskId();
            note("adminCancel " + id);
            int got = op(_ -> admin.tasks(id).cancel());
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
            int t = rnd.nextInt(topics.size());
            String ident = pick(IDENTS);
            note("cancelPending t" + t + " " + ident);
            int got = op(_ -> engine.cancelPending(topics.get(t).name(), ident));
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
                int n = revive ? admin.tasks(arr).revive() : admin.tasks(arr).discard();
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
                    Row row = new Row(newId, d.topic(), d.ident(), false, null, now);
                    row.fairnessKey = d.fairnessKey();
                    row.once = d.once();
                    row.signals = new TreeMap<>(d.signals());
                    if (!row.signals.isEmpty()) {
                        hit("signal.revived");
                    }
                    row.priority = 1;
                    row.runAt = now;
                    queue.put(newId, row);
                    if (row.once != null) {
                        hit("save-once.revived");
                    }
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
            int got = op(_ -> admin.tasks(id).runNow());
            Row row = queue.get(id);
            int expected = 0;
            if (row != null && row.state == 2) {
                row.waitsFor = null;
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
            long got = op(_ -> admin.replay(id)).orElse(-1L);
            Outcome o = Objects.requireNonNull(outcomes.get(id));
            expectNewId(got);
            Row row = new Row(got, o.topic(), o.ident(), false, null, now);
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
            int got = op(_ -> engine.runHousekeepingOnce());

            int expired = 0;
            for (Row r : List.copyOf(queue.values())) {
                if ((r.state == 0 || r.state == 2) && r.expiresAt != null && r.expiresAt <= now) {
                    finish(r, 3);
                    expired++;
                    hit("housekeep.expired");
                }
            }
            int promoted = 0;
            for (Row r : queue.values()) {
                if (r.state == 2 && r.runAt <= now) {
                    if (r.waitsFor != null) {
                        r.signals.put(r.waitsFor, "");
                        r.waitsFor = null;
                        hit("wait.timed-out");
                    }
                    r.state = 0;
                    promoted++;
                    hit("housekeep.promoted");
                }
            }
            int requeued = 0;
            for (Row r : List.copyOf(queue.values())) {
                if (r.state != 1 || r.node == null || isAlive(r.node)) {
                    continue;
                }
                if (r.leaseRequeues >= Math.min(Math.max(5, topics.get(r.topic).attempts()), 100)) {
                    if (r.cancelRequested) {
                        finish(r, 2);
                    } else {
                        kill(r, r.failures);
                        hit("housekeep.crash-loop");
                    }
                } else if (r.cancelRequested) {
                    finish(r, 2);
                } else {
                    putBack(r, now);
                    r.leaseRequeues++;
                    hit("housekeep.requeued");
                }
                requeued++;
            }
            for (Map.Entry<Long, NodeState> e : nodes.entrySet()) {
                NodeState n = e.getValue();
                if (!n.stopped && n.expiresAt <= now) {
                    n.stopped = true;
                    hit("housekeep.node-stopped");
                }
            }
            expect("housekeep promoted+expired+requeued", promoted + expired + requeued, got);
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
                int got = op(c -> {
                    engine.db.sql(Sql.load("node/stop")).set("node", node).update(c);
                    return engine.tasks.settleNodeless(c, node).settled().size();
                });
                NodeState n = Objects.requireNonNull(nodes.get(node));
                n.stopped = true;
                n.expiresAt = Math.min(n.expiresAt, now);
                int expected = 0;
                for (Row r : List.copyOf(queue.values())) {
                    if (r.state == 1 && Objects.equals(r.node, node)) {
                        if (r.cancelRequested) {
                            finish(r, 2);
                        } else {
                            putBack(r, now);
                            hit("unregister.requeued");
                        }
                        expected++;
                    }
                }
                expect("unregister requeued", expected, got);
            }
            workers.set(slot, registerNode());
        }

        private void pauseOrResume() throws SQLException {
            int t = rnd.nextInt(topics.size());
            boolean pause = paused[t] ? rnd.nextInt(5) == 0 : rnd.nextBoolean();
            note((pause ? "pause " : "resume ") + topics.get(t).name());
            boolean got = op(_ -> pause ? admin.topic(topics.get(t).name()).pause() : admin.topic(topics.get(t).name()).resume());
            boolean changed = paused[t] != pause;
            paused[t] = pause;
            expect("pause/resume changed state", changed, got);
        }

        private void completeAndClaim() throws SQLException {
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            int anyTopic = rnd.nextInt(topics.size());
            Row active = queue.get(tok.id());
            int t = active != null ? active.topic : anyTopic;
            int limit = 1 + rnd.nextInt(3);
            TaskStore.Claim claim = claimOf(t, tok.node(), limit, pickCursor(t));
            note("completeAndClaim %s then claim %s limit=%d cursor=%s after=%d"
                .formatted(tok, topics.get(t).name(), limit, claim.cursor(), claim.after()));
            Row row = matching(tok);
            TaskStore.Committed got = commit(
                List.of(new TaskStore.Decided(held(tok), 1, "ok", null)), claim);
            expect("completed before the claim", row != null ? Set.of(tok.id()) : Set.of(), got.settled().keySet());
            if (row != null) {
                finish(row, 1);
            }
            hit(row != null ? "complete-and-claim.ok" : "complete-and-claim.fenced");
            applyClaim(t, claim, got);
        }

        /** Queued tasks get what the new ordering needs: a key, and a slot for those that hold their key back. */
        private void switchOrdering() throws SQLException {
            int t = IntStream.range(0, topics.size()).filter(i -> topics.get(i).name().equals(SWITCHING)).findFirst().orElseThrow();
            TopicConf next = topics.get(t).withOrdering(pick(List.of(Ordering.values())));
            topics.set(t, next);
            switches++;
            note("switchOrdering to " + next.ordering());
            TopicOptions options = next.toOptions().toBuilder().settingsVersion(switches).build();
            op(c -> engine.topicStore.ensure(c, SWITCHING, options));
            hit("switch-ordering");
        }

        /** Only tombstones are old enough to go. */
        private void purge() throws SQLException {
            note("purge");
            op(_ -> engine.purgeOnce());
            windows.removeIf(w -> w.until() <= now);
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT count(*) FROM varde.task_outcome WHERE outcome = 0 AND (dedup_until IS NULL OR dedup_until <= ?)")) {
                ps.setTimestamp(1, Timestamp.from(baseInstant.plusMillis(now)));
                expect("tombstones after a purge", List.of(0L), rows(ps, rs -> rs.getLong(1)));
            }
        }

        // -------------------------------------------------------------------------------------------
        // Model claim
        // -------------------------------------------------------------------------------------------

        private void applyClaim(int t, TaskStore.Claim claim, TaskStore.Committed got) {
            long node = claim.nodeId();
            int limit = claim.limit();
            String cursor = claim.cursor();
            hitUnclaimable(t, node);
            List<ClaimedRow> rows = got.claimed();
            if (!isAlive(node) || paused[t]) {
                expect("claim on a dead node or paused topic", List.of(), claimedTokens(rows));
                return;
            }
            if (rows.size() > limit) {
                fail("the claim took " + rows.size() + " rows, limit " + limit + ": " + claimedTokens(rows));
            }
            switch (topics.get(t).ordering()) {
                case FIFO -> {
                    // Higher priorities than at the cursor count too, but not what is before it in the same one
                    long from = Long.parseLong(cursor);
                    List<Row> picked = ready(t).filter(r -> place(r) > from || place(r) >> 47 < from >> 47)
                        .sorted(CLAIM_ORDER).limit(limit).toList();
                    picked.forEach(r -> activate(r, node));
                    expect("claimed tasks", picked.stream().map(r -> r.id + ":" + r.claims).toList(),
                        rows.stream().map(r -> r.taskId() + ":" + r.claimToken()).toList());
                }
                case SINGULAR -> checkSingularClaim(t, claim, rows);
                case FAIR -> checkFairClaim(t, claim, got);
            }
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
         * Each claimed row is the first one of its key that may run now, so no key gets two. That also goes for a claim that
         * leaves out old tasks: it may miss a key, but not the key's order. A claim that starts at the first key leaves
         * nothing else behind that it had room for.
         */
        private void checkSingularClaim(int t, TaskStore.Claim claim, List<ClaimedRow> rows) {
            List<String> got = claimedTokens(rows);
            Map<Long, Row> heads = singularHeads(t);
            if (claim.cursor().isEmpty()) {
                List<Long> seen = heads.values().stream().filter(head -> ready(t).anyMatch(r -> r.ident.equals(head.ident)
                    && r.id > claim.after())).map(r -> r.id).toList();
                expect("tasks that the SINGULAR claim took of " + seen, Math.min(claim.limit(), seen.size()), rows.size());
                if (seen.size() < heads.size()) {
                    hit("claim.singular-left-out");
                }
            }
            if (rows.isEmpty()) {
                hit("claim.singular-empty");
            }
            for (ClaimedRow c : rows) {
                Row r = heads.remove(c.taskId());
                if (r == null) {
                    fail("SINGULAR claim took #" + c.taskId() + ", which is not the next task of its key: " + got);
                    return;
                }
                if (r.id <= claim.after()) {
                    hit("claim.singular-older-first");
                }
                activate(r, claim.nodeId());
                expect("claim token of #" + r.id, r.claims, c.claimToken());
                hit("claim.singular");
            }
        }

        /**
         * Each claimed row was ready, a key's tasks are taken in its own (priority, id) order, and no key goes over the
         * limit. A claim that starts at the first key takes from the least busy keys first, and says so when it leaves
         * tasks that it had room for. It does not know of keys that only have tasks which it leaves out.
         */
        private void checkFairClaim(int t, TaskStore.Claim claim, TaskStore.Committed committed) {
            int limit = claim.limit();
            List<ClaimedRow> rows = committed.claimed();
            TopicConf conf = topics.get(t);
            List<String> got = claimedTokens(rows);
            Map<String, List<Row>> readyByKey = new TreeMap<>();
            ready(t).sorted(CLAIM_ORDER).forEach(r -> readyByKey.computeIfAbsent(fairnessKeyOf(r), k -> new ArrayList<>()).add(r));
            int cap = conf.maxPerKey() != null ? conf.maxPerKey() : Integer.MAX_VALUE;
            if (readyByKey.keySet().stream().anyMatch(k -> activeFor(t, k) >= cap)) {
                hit("claim.fair-at-limit");
            }
            Map<String, List<Row>> claimedByKey = new TreeMap<>();
            for (ClaimedRow c : rows) {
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
            long available = 0;
            long busiestServed = 0;
            long leastBusyLeft = Long.MAX_VALUE;
            for (Map.Entry<String, List<Row>> e : readyByKey.entrySet()) {
                List<Row> mine = claimedByKey.getOrDefault(e.getKey(), List.of()).stream().sorted(CLAIM_ORDER).toList();
                List<Row> line = e.getValue();
                long active = activeFor(t, e.getKey());
                expect("FAIR claim takes key " + e.getKey() + "'s tasks in order",
                    line.subList(0, mine.size()).stream().map(r -> r.id).toList(), mine.stream().map(r -> r.id).toList());
                if (!mine.isEmpty() && active + mine.size() > cap) {
                    fail("FAIR claim put key " + e.getKey() + " over its limit " + cap + ": " + got);
                }
                if (!mine.isEmpty() && active + mine.size() > 1) {
                    hit("claim.fair-same-key");
                }
                if (line.stream().noneMatch(r -> r.id > claim.after())) {
                    expect("tasks of key " + e.getKey() + ", which are all left out", List.of(), mine);
                    hit("claim.fair-left-out");
                    continue;
                }
                available += Math.max(0, Math.min(line.size(), cap - active));
                if (!mine.isEmpty()) {
                    busiestServed = Math.max(busiestServed, active + mine.size());
                }
                if (mine.size() < line.size() && active + mine.size() < cap) {
                    leastBusyLeft = Math.min(leastBusyLeft, active + mine.size() + 1);
                }
            }
            if (claim.cursor().isEmpty()) {
                if (rows.size() < Math.min(limit, available)) {
                    hit("claim.fair-partial");
                    if (committed.wrapped() || rows.isEmpty()) {
                        fail("FAIR claim took " + rows.size() + " of " + available + " tasks and did not say that more are left");
                    }
                }
                if (busiestServed > leastBusyLeft) {
                    fail("FAIR claim served a key up to " + busiestServed + " running tasks and left one at " + leastBusyLeft + ": " + got);
                }
            }
            for (ClaimedRow c : rows) {
                activate(Objects.requireNonNull(queue.get(c.taskId())), claim.nodeId());
                hit("claim.fair");
            }
        }

        private long activeFor(int t, String key) {
            return queue.values().stream().filter(r -> r.topic == t && r.state == 1 && fairnessKeyOf(r).equals(key)).count();
        }

        private static String fairnessKeyOf(Row r) {
            return r.fairnessKey != null ? r.fairnessKey : r.ident;
        }

        private static List<String> claimedTokens(List<ClaimedRow> rows) {
            return rows.stream()
                .sorted(Comparator.comparingLong(ClaimedRow::taskId))
                .map(r -> r.taskId() + ":" + r.claimToken())
                .toList();
        }

        /** The task of each key that a SINGULAR claim may take now, by id. */
        private Map<Long, Row> singularHeads(int t) {
            LaneBlocking lb = topics.get(t).laneBlocking();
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

        private void activate(Row r, long nodeId) {
            hit("claim.task");
            r.state = 1;
            r.node = nodeId;
            r.claims++;
            r.seen = Map.copyOf(r.signals);
            r.coalescable = false;
        }

        /** The dedup key of a finished task stays taken until its window ends. */
        private void openWindow(Row r) {
            if (r.dedup != null && r.dedupUntil != null && r.dedupUntil > now) {
                windows.add(new Window(r.topic, r.dedup, r.id, r.dedupUntil));
            }
        }

        private void finish(Row r, int outcome) {
            queue.remove(r.id);
            openWindow(r);
            if (outcome != 1 || topics.get(r.topic).succeededRetentionDays() > 0) {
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
                "SELECT task_id, topic_id, identifier, CASE WHEN node_id IS NOT NULL THEN 1 ELSE stage END AS state, claims, failures, priority, node_id, coalescable, "
                    + "dedup_key, lease_requeues, cancel_requested_at IS NOT NULL, "
                    + "(extract(epoch FROM (run_at - ?)) * 1000)::bigint, "
                    + "(extract(epoch FROM (expires_at - ?)) * 1000)::bigint, "
                    + "(extract(epoch FROM (first_failed_at - ?)) * 1000)::bigint, lane_key, "
                    + "CASE WHEN node_id IS NOT NULL AND lane_slot >= 0 THEN -task_id ELSE lane_slot END, system_meta ->> 'once', "
                    + "CASE WHEN stage = 2 THEN suspend_reason END, system_meta ->> 'signals', "
                    + "system_meta ->> 'woken_by' FROM varde.run_queue ORDER BY task_id")) {
                Timestamp baseTs = Timestamp.from(baseInstant);
                ps.setTimestamp(1, baseTs);
                ps.setTimestamp(2, baseTs);
                ps.setTimestamp(3, baseTs);
                dbQueue = rows(ps, rs -> String.join(" ",
                    "#" + rs.getLong(1), "t" + rs.getInt(2), rs.getString(3), "s" + rs.getInt(4),
                    "c" + rs.getInt(5), "f" + rs.getInt(6), "p" + rs.getInt(7), "n" + nullableLong(rs, 8),
                    rs.getBoolean(9) ? "coalescable" : "-", "d" + rs.getString(10),
                    "lr" + rs.getInt(11), rs.getBoolean(12) ? "cancel" : "-", "run" + rs.getLong(13),
                    "exp" + nullableLong(rs, 14), "ff" + nullableLong(rs, 15), "key " + rs.getString(16),
                    "slot " + nullableLong(rs, 17), "once " + rs.getString(18), "waits for " + rs.getString(19),
                    "signals " + new TreeMap<>(HeadersJson.decode(rs.getString(20))), "woken by " + rs.getString(21)));
            }
            List<String> modelQueue = queue.values().stream().map(r -> String.join(" ",
                "#" + r.id, "t" + topicIds[r.topic], r.ident, "s" + r.state, "c" + r.claims, "f" + r.failures,
                "p" + r.priority, "n" + r.node, r.coalescable ? "coalescable" : "-", "d" + r.dedup,
                "lr" + r.leaseRequeues, r.cancelRequested ? "cancel" : "-", "run" + r.runAt, "exp" + r.expiresAt,
                "ff" + r.firstFailedAt, "key " + laneKeyOf(r), "slot " + laneSlotOf(r), "once " + r.once,
                "waits for " + r.waitsFor, "signals " + r.signals, "woken by " + r.wokenBy))
                .toList();
            expect("run_queue", modelQueue, dbQueue);

            List<String> dbDead;
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT task_id, topic_id, identifier, claims, failures, system_meta ->> 'once', system_meta ->> 'signals' FROM varde.task_outcome WHERE outcome = 6 ORDER BY task_id")) {
                dbDead = rows(ps, rs -> String.join(" ", "#" + rs.getLong(1), "t" + rs.getInt(2), rs.getString(3),
                    "c" + rs.getInt(4), "f" + rs.getInt(5), "once " + rs.getString(6),
                    "signals " + new TreeMap<>(HeadersJson.decode(rs.getString(7)))));
            }
            List<String> modelDead = dead.values().stream().map(d -> String.join(" ", "#" + d.id(), "t" + topicIds[d.topic()],
                d.ident(), "c" + d.claims(), "f" + d.failures(), "once " + d.once(), "signals " + d.signals())).toList();
            expect("dead letters", modelDead, dbDead);

            List<String> dbOutcomes;
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT task_id, outcome, topic_id, identifier FROM varde.task_outcome WHERE outcome BETWEEN 1 AND 5 ORDER BY task_id")) {
                dbOutcomes = rows(ps, rs -> "#" + rs.getLong(1) + " o" + rs.getShort(2) + " t" + rs.getInt(3) + " " + rs.getString(4));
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

        private record Token(long id, int claims, long createdAt, long node) {
            @Override
            public String toString() {
                return "#" + id + "/c" + claims + "/t" + createdAt + "/n" + node;
            }
        }

        private @Nullable Token activeToken() {
            List<Row> active = queue.values().stream().filter(r -> r.state == 1).toList();
            if (active.isEmpty()) {
                if (outcomes.isEmpty() || rnd.nextInt(3) != 0) {
                    return null;
                }
                long finished = new ArrayList<>(outcomes.keySet()).get(rnd.nextInt(outcomes.size()));
                return new Token(finished, 1, now, workers.getFirst());
            }
            return token(pick(active));
        }

        /** The claim of an active task, or one that looks like it. */
        private Token token(Row r) {
            long node = Objects.requireNonNull(r.node);
            return switch (rnd.nextInt(16)) {
                case 0, 1 -> new Token(r.id, r.claims - 1, r.createdAt, node);
                case 2 -> new Token(r.id, r.claims, r.createdAt - 1, node); // a task that a failover lost, and that had the same id
                case 3 -> new Token(r.id, r.claims, r.createdAt, pick(workers)); // a claim that a failover lost, and that looks the same
                default -> new Token(r.id, r.claims, r.createdAt, node);
            };
        }

        private @Nullable Row matching(Token tok) {
            Row r = queue.get(tok.id());
            if (r != null && r.state == 1 && r.claims == tok.claims()) {
                if (r.createdAt == tok.createdAt() && Objects.equals(r.node, tok.node())) {
                    return r;
                }
                hit(r.createdAt == tok.createdAt() ? "fence.other-node" : "fence.other-task");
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
            long id = op(c -> engine.db.sql(Sql.load("node/register")).set("name", "rnd-node").set("topics", null)
                .set("lease_ms", LEASE_MS)
                .list(c, rs -> rs.getLong(1))).getFirst();
            nodes.put(id, new NodeState(now + LEASE_MS));
            return id;
        }

        private @Nullable String laneKeyOf(Row r) {
            return switch (topics.get(r.topic).ordering()) {
                case FIFO -> null;
                case SINGULAR -> r.ident;
                case FAIR -> fairnessKeyOf(r);
            };
        }

        /** Set on tasks that hold back others of their key. */
        private @Nullable Long laneSlotOf(Row r) {
            return switch (topics.get(r.topic).ordering()) {
                case FIFO -> null;
                case SINGULAR -> r.state == 1 || r.state == 3 || (r.state == 2 && r.claims > 0) ? Long.valueOf(-r.id) : null;
                case FAIR -> r.state == 1 ? Long.valueOf(-r.id) : null;
            };
        }

        /** Runs {@code work} in a transaction at the model's clock. */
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

        private void verifyPayloadByte(long taskId, byte expected) throws SQLException {
            try (PreparedStatement ps = conn.prepareStatement("SELECT payload FROM varde.run_queue WHERE task_id = ?")) {
                ps.setLong(1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    expect("merged row exists", true, rs.next());
                    byte[] actual = rs.getBytes(1);
                    expect("merged payload byte", expected, actual != null && actual.length == 1 ? actual[0] : null);
                }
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
    }

    /** Hands the test's connection to the engine, whose transactions then all run inside the test's own. */
    private static final class SharedConnection {
        private final Connection conn;
        private boolean autoCommit = true;

        SharedConnection(Connection conn) {
            this.conn = conn;
        }

        DataSource dataSource() {
            return proxy(DataSource.class, (method, _) -> {
                if (method.getName().equals("getConnection")) {
                    return proxy(Connection.class, this::call);
                }
                throw new UnsupportedOperationException(method.toString());
            });
        }

        private @Nullable Object call(Method method, Object[] args) throws Throwable {
            switch (method.getName()) {
                case "getAutoCommit":
                    return autoCommit;
                case "setAutoCommit":
                    autoCommit = (Boolean) args[0];
                    return null;
                case "commit", "rollback", "close":
                    return null;
                default:
                    try {
                        return method.invoke(conn, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
            }
        }

        @FunctionalInterface
        private interface Handler {
            @Nullable Object call(Method method, Object[] args) throws Throwable;
        }

        private static <T> T proxy(Class<T> type, Handler handler) {
            return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type },
                (_, method, args) -> handler.call(method, args)));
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
