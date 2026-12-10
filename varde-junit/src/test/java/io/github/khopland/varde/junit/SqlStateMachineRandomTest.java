package io.github.khopland.varde.junit;

import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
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

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/**
 * Seeded random-sequence test of the PL/pgSQL state machine against a small in-memory reference model.
 *
 * <p>Each step runs one operation (push in every insertion mode, claim, complete, fail, later, filter,
 * cancel, revive, discard, run-now, replay, housekeeping, node loss, pause/resume, and fenced probes with
 * stale claim tokens) against embedded Postgres, then compares every row of {@code run_queue},
 * {@code dead_letter}, {@code task_outcome}, and node liveness with the model. Every operation runs in its own
 * transaction with {@code varde.clock_offset} set so that {@code varde.tx_now()} equals the model's virtual
 * clock exactly, which keeps timestamps comparable to the millisecond.
 *
 * <p>CI runs a fixed set of seeds. For a longer run pass {@code -Dvarde.random.seeds=count:200} (fresh random
 * seeds, printed) or a comma-separated list, and {@code -Dvarde.random.steps=2000}. A failure names its seed and
 * the operations leading up to it, so it can be replayed with {@code -Dvarde.random.seeds=<seed>}.
 */
class SqlStateMachineRandomTest {

    private static final long MINUTE = 60_000L;
    private static final long LEASE_MS = 365L * 24 * 60 * MINUTE;
    private static final List<String> IDENTS = List.of("k1", "k2", "k3");
    private static final List<String> DEDUPS = List.of("d1", "d2");

    private record TopicConf(
        String name,
        int ordering,
        boolean blockDl,
        int maxGroup,
        long initialMs,
        double multiplier,
        long maxMs,
        int attempts,
        @Nullable Long budgetMs
    ) {}

    private static final List<TopicConf> TOPICS = List.of(
        new TopicConf("rnd-fifo", 0, false, 0, MINUTE, 2.0, 4 * MINUTE, 3, null),
        new TopicConf("rnd-group", 0, false, 1, MINUTE, 2.0, 4 * MINUTE, 6, 2 * MINUTE),
        new TopicConf("rnd-sing-block", 1, true, 0, MINUTE, 2.0, 4 * MINUTE, 3, null),
        new TopicConf("rnd-sing", 1, false, 0, 2 * MINUTE, 1.0, 2 * MINUTE, 2, null)
    );

    /** Paths every CI run must reach, so a change to the generator cannot quietly stop testing them. */
    private static final List<String> REQUIRED_COVERAGE = List.of(
        "push.append", "push.coalesce-merge", "push.dedup-hit", "push.delayed",
        "claim.task", "claim.cancel-on-claim", "claim.paused", "claim.dead-node", "claim.group-cap",
        "claim.singular-blocked", "claim.singular-dead-letter-blocked",
        "fence.refused", "complete", "fail.retry", "fail.dead", "fail.budget", "fail.cancel-honoured",
        "later", "filter", "cancel.active", "cancel.queued", "cancel.request",
        "revive", "discard", "run-now", "replay",
        "housekeep.promoted", "housekeep.expired", "housekeep.requeued", "housekeep.node-stopped",
        "unregister.requeued", "complete-and-claim.ok", "complete-and-claim.rolled-back");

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
            return LongStream.rangeClosed(1, 12).boxed().toList();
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
        @Nullable String group;
        final boolean coalescable;
        final @Nullable String dedup;
        int leaseRequeues;
        boolean cancelRequested;
        long runAt;
        @Nullable Long expiresAt;
        @Nullable Long firstFailedAt;

        Row(long id, int topic, String ident, boolean coalescable, @Nullable String dedup) {
            this.id = id;
            this.topic = topic;
            this.ident = ident;
            this.coalescable = coalescable;
            this.dedup = dedup;
        }
    }

    private record Dead(long id, int topic, String ident, @Nullable String group, int claims, int failures) {}

    private record Outcome(int code, int topic, String ident) {}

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
        private final short[] topicIds = new short[TOPICS.size()];
        private final boolean[] paused = new boolean[TOPICS.size()];
        private final Map<String, Integer> shardOf = new HashMap<>();
        private final TreeMap<Long, Row> queue = new TreeMap<>();
        private final TreeMap<Long, Dead> dead = new TreeMap<>();
        private final TreeMap<Long, Outcome> outcomes = new TreeMap<>();
        private final TreeMap<Long, NodeState> nodes = new TreeMap<>();
        private final List<Long> workers = new ArrayList<>();
        private final Map<String, Integer> coverage = new TreeMap<>();
        private final Connection conn;
        private String base = "";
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
            try (PreparedStatement ps = conn.prepareStatement("SELECT date_trunc('second', now())::text");
                 ResultSet rs = ps.executeQuery()) {
                rs.next();
                base = rs.getString(1);
            }
            op(c -> {
                // The clock moves at most 5 minutes per step, so long runs need partitions further ahead
                int daysAhead = Math.max(14, steps * 5 / (24 * 60) + 2);
                exec(c, "SELECT varde.ensure_partitions(varde.tx_now(), 1, " + daysAhead + ")");
                for (int i = 0; i < TOPICS.size(); i++) {
                    TopicConf t = TOPICS.get(i);
                    try (PreparedStatement ps = c.prepareStatement(
                        "SELECT varde._ensure_topic(?, ?::smallint, ?, ?, ?, ?, ?, 0.0, ?, ?, 7, 0)")) {
                        ps.setString(1, t.name());
                        ps.setInt(2, t.ordering());
                        ps.setBoolean(3, t.blockDl());
                        ps.setInt(4, t.maxGroup());
                        ps.setLong(5, t.initialMs());
                        ps.setDouble(6, t.multiplier());
                        ps.setLong(7, t.maxMs());
                        ps.setInt(8, t.attempts());
                        setNullableLong(ps, 9, t.budgetMs());
                        try (ResultSet rs = ps.executeQuery()) {
                            rs.next();
                            topicIds[i] = rs.getShort(1);
                        }
                    }
                }
                for (String ident : IDENTS) {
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

        // -------------------------------------------------------------------------------------------
        // Operation selection
        // -------------------------------------------------------------------------------------------

        private void randomOperation() throws SQLException {
            int roll = rnd.nextInt(100);
            if (roll < 26) {
                push();
            } else if (roll < 44) {
                claim();
            } else if (roll < 50) {
                complete();
            } else if (roll < 58) {
                failTask();
            } else if (roll < 61) {
                later();
            } else if (roll < 63) {
                filterOrCancelActive();
            } else if (roll < 66) {
                adminCancel();
            } else if (roll < 69) {
                reviveOrDiscard();
            } else if (roll < 71) {
                runNow();
            } else if (roll < 73) {
                replay();
            } else if (roll < 80) {
                advanceClock();
            } else if (roll < 88) {
                housekeep();
            } else if (roll < 92) {
                loseNode();
            } else if (roll < 94) {
                pauseOrResume();
            } else {
                completeAndClaim();
            }
        }

        // -------------------------------------------------------------------------------------------
        // Operations: each runs against Postgres and the model, and compares the return values
        // -------------------------------------------------------------------------------------------

        private void push() throws SQLException {
            int t = rnd.nextInt(TOPICS.size());
            String ident = pick(IDENTS);
            int kind = rnd.nextInt(10);
            boolean coalesce = kind >= 6 && kind <= 8;
            String dedup = kind == 9 ? pick(DEDUPS) : null;
            int priority = rnd.nextInt(4) == 0 ? 1 : 0;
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
            String group = t == 1 ? pickGroup() : (rnd.nextInt(5) == 0 ? "g1" : null);
            String mode = coalesce ? "coalesce" : (dedup != null ? "dedup:" + dedup : "append");
            note("push %s %s %s prio=%d delay=%d ttl=%s group=%s".formatted(
                TOPICS.get(t).name(), ident, mode, priority, delay, ttl, group));

            long id = op(c -> {
                try (PreparedStatement ps = c.prepareStatement(
                    "SELECT varde.push(?, ?, '\\x00'::bytea, 'bin', '{}'::jsonb, ?, ?, ?, ?, "
                        + "CASE WHEN ?::bigint IS NULL THEN NULL ELSE varde.tx_now() + (?::bigint * interval '1 millisecond') END, "
                        + "CASE WHEN ?::bigint IS NULL THEN NULL ELSE varde.tx_now() + (?::bigint * interval '1 millisecond') END)")) {
                    ps.setString(1, TOPICS.get(t).name());
                    ps.setString(2, ident);
                    ps.setBoolean(3, coalesce);
                    ps.setInt(4, priority);
                    ps.setString(5, group);
                    ps.setString(6, dedup);
                    Long runDelay = delay > 0 ? delay : null;
                    setNullableLong(ps, 7, runDelay);
                    setNullableLong(ps, 8, runDelay);
                    setNullableLong(ps, 9, ttl);
                    setNullableLong(ps, 10, ttl);
                    try (ResultSet rs = ps.executeQuery()) {
                        rs.next();
                        return rs.getLong(1);
                    }
                }
            });

            long runAt = now + delay;
            Long expiresAt = ttl != null ? now + ttl : null;
            if (dedup != null) {
                Row existing = queue.values().stream()
                    .filter(r -> r.topic == t && dedup.equals(r.dedup)).findFirst().orElse(null);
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
                    if (group != null) {
                        existing.group = group;
                    }
                    hit("push.coalesce-merge");
                    return;
                }
            }
            expectNewId(id);
            Row row = new Row(id, t, ident, coalesce, dedup);
            row.priority = priority;
            row.group = group;
            row.runAt = runAt;
            row.state = runAt <= now ? 0 : 2;
            row.expiresAt = expiresAt;
            queue.put(id, row);
            hit(row.state == 2 ? "push.delayed" : "push.append");
        }

        private void claim() throws SQLException {
            int t = rnd.nextInt(TOPICS.size());
            long node = pickClaimingNode();
            int limit = 1 + rnd.nextInt(3);
            int startShard = rnd.nextInt(64);
            note("claim %s node=%d limit=%d shard=%d".formatted(TOPICS.get(t).name(), node, limit, startShard));
            List<String> got = op(c -> {
                try (PreparedStatement ps = c.prepareStatement(
                    "SELECT task_id, claims FROM varde._claim(?, ?, ?, ?) ORDER BY task_id")) {
                    ps.setShort(1, topicIds[t]);
                    ps.setLong(2, node);
                    ps.setInt(3, limit);
                    ps.setInt(4, startShard);
                    return rows(ps, rs -> rs.getLong(1) + ":" + rs.getInt(2));
                }
            });
            expect("claimed tasks", modelClaim(t, node, limit, startShard), got);
        }

        private void complete() throws SQLException {
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            note("complete " + tok);
            int got = op(c -> queryInt(c, "SELECT varde._complete_batch(?, ARRAY[?::bigint], ARRAY[?::int])",
                tok.node(), tok.id(), tok.claims()));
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
            int kind = roll < 10 ? 0 : (roll < 15 ? 1 : 2);
            Long retryMs = switch (rnd.nextInt(10)) {
                case 7 -> 0L;
                case 8, 9 -> 2 * MINUTE;
                default -> null;
            };
            note("fail %s kind=%d retryMs=%s".formatted(tok, kind, retryMs));
            List<String> got = op(c -> {
                try (PreparedStatement ps = c.prepareStatement(
                    "SELECT task_id, dead, (extract(epoch FROM (next_run - ?::timestamptz)) * 1000)::bigint "
                        + "FROM varde._fail_batch(?, ARRAY[?::bigint], ARRAY[?::int], ARRAY[?::smallint], ARRAY['err'], ARRAY[?::bigint])")) {
                    ps.setString(1, base);
                    ps.setLong(2, tok.node());
                    ps.setLong(3, tok.id());
                    ps.setInt(4, tok.claims());
                    ps.setInt(5, kind);
                    setNullableLong(ps, 6, retryMs);
                    return rows(ps, rs -> rs.getLong(1) + ":" + rs.getBoolean(2) + ":" + nullableLong(rs, 3));
                }
            });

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
                        dead.put(row.id, new Dead(row.id, row.topic, row.ident, row.group, row.claims, newFailures));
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
                            delayMs = Math.max(0, Math.min(conf.maxMs(), Math.round(raw)));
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
            int got = op(c -> queryInt(c,
                "SELECT varde._later_batch(?, ARRAY[?::bigint], ARRAY[?::int], "
                    + "ARRAY[varde.tx_now() + (?::bigint * interval '1 millisecond')])",
                tok.node(), tok.id(), tok.claims(), delay));
            Row row = matching(tok);
            int expected = 0;
            if (row != null) {
                row.runAt = now + delay;
                row.state = row.runAt <= now ? 0 : 2;
                row.node = null;
                row.cancelRequested = false;
                expected = 1;
                hit("later");
            }
            expect("later count", expected, got);
        }

        private void filterOrCancelActive() throws SQLException {
            Token tok = activeToken();
            if (tok == null) {
                return;
            }
            boolean filter = rnd.nextBoolean();
            note((filter ? "filter " : "cancelActive ") + tok);
            int got = op(c -> filter
                ? queryInt(c, "SELECT varde._filter_batch(?, ARRAY[?::bigint], ARRAY[?::int], ARRAY['skip'])",
                    tok.node(), tok.id(), tok.claims())
                : queryInt(c, "SELECT varde._cancel_active_batch(?, ARRAY[?::bigint], ARRAY[?::int])",
                    tok.node(), tok.id(), tok.claims()));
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
            int got = op(c -> queryInt(c, "SELECT COALESCE(sum(affected), 0)::int FROM varde._cancel_tasks(ARRAY[?::bigint])", id));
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

        private void reviveOrDiscard() throws SQLException {
            List<Long> ids = new ArrayList<>();
            for (long id : dead.keySet()) {
                if (rnd.nextInt(3) == 0) {
                    ids.add(id);
                }
            }
            if (rnd.nextInt(4) == 0) {
                ids.add(-1L); // never a dead letter
            }
            if (ids.isEmpty()) {
                return;
            }
            boolean revive = rnd.nextInt(3) != 0;
            note((revive ? "revive " : "discard ") + ids);
            Long[] arr = ids.toArray(Long[]::new);
            String fn = revive ? "varde._revive_dead_letters" : "varde._discard_dead_letters";
            List<Long> newIds = new ArrayList<>();
            int got = op(c -> {
                int n;
                try (PreparedStatement ps = c.prepareStatement("SELECT COALESCE(sum(affected), 0)::int FROM " + fn + "(?)")) {
                    ps.setArray(1, c.createArrayOf("bigint", arr));
                    try (ResultSet rs = ps.executeQuery()) {
                        rs.next();
                        n = rs.getInt(1);
                    }
                }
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
            if (revive) {
                expect("revived task count", hit.size(), newIds.size());
                for (int i = 0; i < hit.size(); i++) {
                    Dead d = hit.get(i);
                    long newId = newIds.get(i);
                    expectNewId(newId);
                    dead.remove(d.id());
                    Row row = new Row(newId, d.topic(), d.ident(), false, null);
                    row.group = d.group();
                    row.priority = 1;
                    row.runAt = now;
                    queue.put(newId, row);
                    hit("revive");
                }
            } else {
                expect("discard creates no tasks", List.of(), newIds);
                for (Dead d : hit) {
                    dead.remove(d.id());
                    outcomes.put(d.id(), new Outcome(4, d.topic(), d.ident()));
                    hit("discard");
                }
            }
        }

        private void runNow() throws SQLException {
            long id = pickTaskId();
            note("runNow " + id);
            int got = op(c -> queryInt(c, "SELECT COALESCE(sum(affected), 0)::int FROM varde._run_now(ARRAY[?::bigint])", id));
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
                try (PreparedStatement ps = c.prepareStatement(
                    "SELECT task_id FROM varde._replay_outcome(?, (SELECT completed_at FROM varde.task_outcome WHERE task_id = ?))")) {
                    ps.setLong(1, id);
                    ps.setLong(2, id);
                    List<Long> out = rows(ps, rs -> rs.getLong(1));
                    return out.isEmpty() ? -1L : out.getFirst();
                }
            });
            Outcome o = Objects.requireNonNull(outcomes.get(id));
            expectNewId(got);
            Row row = new Row(got, o.topic(), o.ident(), false, null);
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
                try (PreparedStatement ps = c.prepareStatement(
                    "SELECT promoted, expired_ttl, requeued FROM varde._promote_and_expire(500)")) {
                    return rows(ps, rs -> rs.getInt(1) + "/" + rs.getInt(2) + "/" + rs.getInt(3)).getFirst();
                }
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
                    dead.put(r.id, new Dead(r.id, r.topic, r.ident, r.group, r.claims, r.failures));
                    hit("housekeep.crash-loop");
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

        /**
         * Loses a worker, usually one holding a task so that the loss matters: preferably a task with a pending
         * cancel request (so the requeued task is later cancelled on claim) or the task requeued most often (so
         * repeated losses reach the crash-loop guard).
         */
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
                op(c -> {
                    try (PreparedStatement ps = c.prepareStatement(
                        "UPDATE varde.node SET expires_at = varde.tx_now() - interval '1 minute' WHERE id = ?")) {
                        ps.setLong(1, node);
                        ps.executeUpdate();
                    }
                    return null;
                });
                Objects.requireNonNull(nodes.get(node)).expiresAt = now - MINUTE;
            } else {
                int got = op(c -> queryInt(c, "SELECT varde._unregister_node(?)", node));
                NodeState n = Objects.requireNonNull(nodes.get(node));
                n.stopped = true;
                n.expiresAt = Math.min(n.expiresAt, now);
                int expected = 0;
                for (Row r : queue.values()) {
                    if (r.state == 1 && Objects.equals(r.node, node)) {
                        r.state = 0;
                        r.node = null;
                        expected++;
                        hit("unregister.requeued");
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
            boolean got = op(c -> {
                try (PreparedStatement ps = c.prepareStatement(
                    pause ? "SELECT varde._pause_topic(?)" : "SELECT varde._resume_topic(?)")) {
                    ps.setShort(1, topicIds[t]);
                    try (ResultSet rs = ps.executeQuery()) {
                        rs.next();
                        return rs.getBoolean(1);
                    }
                }
            });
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
            @Nullable List<String> got;
            try {
                got = op(c -> {
                    try (PreparedStatement ps = c.prepareStatement(
                        "SELECT task_id, claims FROM varde._complete_and_claim(?, ARRAY[?::bigint], ARRAY[?::int], ?, ?, ?) "
                            + "ORDER BY task_id")) {
                        ps.setLong(1, tok.node());
                        ps.setLong(2, tok.id());
                        ps.setInt(3, tok.claims());
                        ps.setShort(4, topicIds[t]);
                        ps.setInt(5, limit);
                        ps.setInt(6, startShard);
                        return rows(ps, rs -> rs.getLong(1) + ":" + rs.getInt(2));
                    }
                });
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
            expect("complete_and_claim claimed tasks", modelClaim(t, tok.node(), limit, startShard), got);
        }

        // -------------------------------------------------------------------------------------------
        // Model claim (mirrors varde._claim and varde._singular_candidates)
        // -------------------------------------------------------------------------------------------

        private List<String> modelClaim(int t, long nodeId, int limit, int startShard) {
            List<Row> picked = new ArrayList<>();
            TopicConf conf = TOPICS.get(t);
            if (ready(t).findAny().isPresent()) {
                if (!isAlive(nodeId)) {
                    hit("claim.dead-node");
                } else if (paused[t]) {
                    hit("claim.paused");
                }
            }
            if (limit <= 0 || !isAlive(nodeId) || paused[t]) {
                return List.of();
            }
            if (conf.ordering() == 0 && conf.maxGroup() == 0) {
                for (Row r : ready(t).filter(r -> r.cancelRequested).sorted(CLAIM_ORDER).limit(limit).toList()) {
                    finish(r, 2);
                }
                for (Row r : ready(t).filter(r -> !r.cancelRequested).sorted(CLAIM_ORDER).limit(limit).toList()) {
                    activate(r, nodeId, picked);
                }
            } else if (conf.ordering() == 0) {
                Map<String, Long> activeAtStart = activeByGroup(t);
                List<Row> candidates = ready(t)
                    .filter(r -> r.group == null || conf.maxGroup() == 0
                        || activeAtStart.getOrDefault(r.group, 0L) < conf.maxGroup())
                    .sorted(CLAIM_ORDER).limit(limit * 4L).toList();
                for (Row r : candidates) {
                    if (picked.size() >= limit) {
                        break;
                    }
                    if (r.cancelRequested) {
                        finish(r, 2);
                        continue;
                    }
                    if (r.group != null && conf.maxGroup() > 0
                        && activeByGroup(t).getOrDefault(r.group, 0L) >= conf.maxGroup()) {
                        hit("claim.group-cap");
                        continue;
                    }
                    activate(r, nodeId, picked);
                }
                if (ready(t).anyMatch(r -> r.group != null && activeAtStart.getOrDefault(r.group, 0L) >= conf.maxGroup())) {
                    hit("claim.group-cap");
                }
            } else {
                if (ready(t).findAny().isEmpty()) {
                    return List.of();
                }
                List<String> seen = new ArrayList<>();
                for (int offset = 0; offset < 64; offset++) {
                    if (picked.size() >= limit) {
                        break;
                    }
                    int shard = ((startShard & 63) + offset) & 63;
                    if (ready(t).noneMatch(r -> shard(r.ident) == shard)) {
                        continue;
                    }
                    List<Row> candidates = singularCandidates(t, shard, conf.blockDl(), (limit - picked.size()) * 4);
                    for (Row r : candidates) {
                        if (picked.size() >= limit) {
                            break;
                        }
                        if (seen.contains(r.ident)) {
                            continue;
                        }
                        seen.add(r.ident);
                        if (r.cancelRequested) {
                            finish(r, 2);
                            seen.remove(r.ident);
                            continue;
                        }
                        if (r.group != null && conf.maxGroup() > 0
                            && activeByGroup(t).getOrDefault(r.group, 0L) >= conf.maxGroup()) {
                            continue;
                        }
                        activate(r, nodeId, picked);
                    }
                }
            }
            return picked.stream().sorted(Comparator.comparingLong(r -> r.id)).map(r -> r.id + ":" + r.claims).toList();
        }

        private List<Row> singularCandidates(int t, int shard, boolean blockDl, int limit) {
            for (Row q : ready(t).filter(q -> shard(q.ident) == shard).toList()) {
                if (blockDl && dead.values().stream().anyMatch(d -> d.topic() == t && d.ident().equals(q.ident))) {
                    hit("claim.singular-dead-letter-blocked");
                } else if (queue.values().stream().anyMatch(o -> o.topic == t && o.ident.equals(q.ident)
                    && (o.state == 1 || (o.state == 2 && o.claims > 0 && CLAIM_ORDER.compare(o, q) < 0)))) {
                    hit("claim.singular-blocked");
                }
            }
            return ready(t)
                .filter(q -> shard(q.ident) == shard)
                .filter(q -> queue.values().stream().noneMatch(a -> a.topic == t && a.ident.equals(q.ident) && a.state == 1))
                .filter(q -> queue.values().stream().noneMatch(w -> w.topic == t && w.ident.equals(q.ident)
                    && w.state == 2 && w.claims > 0 && CLAIM_ORDER.compare(w, q) < 0))
                .filter(q -> !blockDl || dead.values().stream().noneMatch(d -> d.topic() == t && d.ident().equals(q.ident)))
                .sorted(CLAIM_ORDER)
                .limit(limit)
                .toList();
        }

        private Stream<Row> ready(int t) {
            return queue.values().stream().filter(r -> r.topic == t && r.state == 0);
        }

        private Map<String, Long> activeByGroup(int t) {
            Map<String, Long> out = new HashMap<>();
            for (Row r : queue.values()) {
                if (r.topic == t && r.state == 1 && r.group != null) {
                    out.merge(r.group, 1L, Long::sum);
                }
            }
            return out;
        }

        private void activate(Row r, long nodeId, List<Row> picked) {
            hit("claim.task");
            r.state = 1;
            r.node = nodeId;
            r.claims++;
            picked.add(r);
        }

        private void finish(Row r, int outcome) {
            if (outcome == 2 && r.state == 0 && r.cancelRequested) {
                hit("claim.cancel-on-claim");
            }
            queue.remove(r.id);
            outcomes.put(r.id, new Outcome(outcome, r.topic, r.ident));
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
                "SELECT task_id, topic_id, identifier, state, claims, failures, priority, node_id, group_key, coalescable, "
                    + "dedup_key, lease_requeues, cancel_requested_at IS NOT NULL, "
                    + "(extract(epoch FROM (run_at - ?::timestamptz)) * 1000)::bigint, "
                    + "(extract(epoch FROM (expires_at - ?::timestamptz)) * 1000)::bigint, "
                    + "(extract(epoch FROM (first_failed_at - ?::timestamptz)) * 1000)::bigint "
                    + "FROM varde.run_queue ORDER BY task_id")) {
                ps.setString(1, base);
                ps.setString(2, base);
                ps.setString(3, base);
                dbQueue = rows(ps, rs -> String.join(" ",
                    "#" + rs.getLong(1), "t" + rs.getShort(2), rs.getString(3), "s" + rs.getInt(4),
                    "c" + rs.getInt(5), "f" + rs.getInt(6), "p" + rs.getInt(7), "n" + nullableLong(rs, 8),
                    "g" + rs.getString(9), rs.getBoolean(10) ? "coalescable" : "-", "d" + rs.getString(11),
                    "lr" + rs.getInt(12), rs.getBoolean(13) ? "cancel" : "-", "run" + rs.getLong(14),
                    "exp" + nullableLong(rs, 15), "ff" + nullableLong(rs, 16)));
            }
            List<String> modelQueue = queue.values().stream().map(r -> String.join(" ",
                "#" + r.id, "t" + topicIds[r.topic], r.ident, "s" + r.state, "c" + r.claims, "f" + r.failures,
                "p" + r.priority, "n" + r.node, "g" + r.group, r.coalescable ? "coalescable" : "-", "d" + r.dedup,
                "lr" + r.leaseRequeues, r.cancelRequested ? "cancel" : "-", "run" + r.runAt, "exp" + r.expiresAt,
                "ff" + r.firstFailedAt)).toList();
            expect("run_queue", modelQueue, dbQueue);

            List<String> dbDead;
            try (PreparedStatement ps = conn.prepareStatement(
                "SELECT task_id, topic_id, identifier, group_key, claims, failures FROM varde.dead_letter ORDER BY task_id")) {
                dbDead = rows(ps, rs -> String.join(" ", "#" + rs.getLong(1), "t" + rs.getShort(2), rs.getString(3),
                    "g" + rs.getString(4), "c" + rs.getInt(5), "f" + rs.getInt(6)));
            }
            List<String> modelDead = dead.values().stream().map(d -> String.join(" ", "#" + d.id(), "t" + topicIds[d.topic()],
                d.ident(), "g" + d.group(), "c" + d.claims(), "f" + d.failures())).toList();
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

        /** A real active task's fencing token, or (one time in five) a stale or wrong one. */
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
                return -1L; // never a task
            }
            List<Long> ids = new ArrayList<>(queue.keySet());
            return ids.get(rnd.nextInt(ids.size()));
        }

        private long pickClaimingNode() {
            if (rnd.nextInt(10) == 0) {
                List<Long> all = new ArrayList<>(nodes.keySet());
                return all.get(rnd.nextInt(all.size())); // possibly dead or stopped
            }
            return workers.get(rnd.nextInt(workers.size()));
        }

        private long registerNode() throws SQLException {
            long id = op(c -> {
                try (PreparedStatement ps = c.prepareStatement("SELECT varde._register_node('rnd-node', ?)")) {
                    ps.setLong(1, LEASE_MS);
                    try (ResultSet rs = ps.executeQuery()) {
                        rs.next();
                        return rs.getLong(1);
                    }
                }
            });
            nodes.put(id, new NodeState(now + LEASE_MS));
            return id;
        }

        private <R> R op(SqlWork<R> work) throws SQLException {
            conn.setAutoCommit(false);
            try {
                try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT set_config('varde.clock_offset', "
                        + "((?::timestamptz + (?::bigint * interval '1 millisecond')) - now())::text, true)")) {
                    ps.setString(1, base);
                    ps.setLong(2, now);
                    ps.execute();
                }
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

        private @Nullable String pickGroup() {
            return switch (rnd.nextInt(3)) {
                case 0 -> null;
                case 1 -> "g1";
                default -> "g2";
            };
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

    private static int queryInt(Connection c, String sql, Object... params) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private static void exec(Connection c, String sql) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.execute();
        }
    }

    private static void setNullableLong(PreparedStatement ps, int index, @Nullable Long value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.BIGINT);
        } else {
            ps.setLong(index, value);
        }
    }

    private static @Nullable Long nullableLong(ResultSet rs, int index) throws SQLException {
        long v = rs.getLong(index);
        return rs.wasNull() ? null : v;
    }
}
