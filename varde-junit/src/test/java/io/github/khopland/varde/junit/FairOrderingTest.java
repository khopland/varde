package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeName;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link Ordering#FAIR}: keys take turns, and {@code maxConcurrencyPerKey} holds across workers and nodes. */
class FairOrderingTest {

    private static final Duration WAIT = Duration.ofSeconds(30);

    @VardeName("fair-tenants")
    interface TenantTopic extends TopicHandler<String> {}

    private static final String TENANTS = SpecResolver.topicName(TenantTopic.class);

    private static TaskDraft<String> task(String identifier, String tenant) {
        return TaskDraft.builder(TenantTopic.class, identifier).payload(tenant).fairnessKey(tenant).build();
    }

    private static List<TaskDraft<String>> tasks(String tenant, int count) {
        List<TaskDraft<String>> drafts = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            drafts.add(task(tenant + "-" + i, tenant));
        }
        return drafts;
    }

    private static int laneShard(DataSource ds, String key) throws SQLException {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT hashtext(?) & 63")) {
            ps.setString(1, key);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    /** A key other than {@code key} on the same shard, so both compete inside one shard's claim. */
    private static String keyOnSameShard(DataSource ds, String key) throws SQLException {
        int shard = laneShard(ds, key);
        for (int i = 0; ; i++) {
            String candidate = "light-" + i;
            if (laneShard(ds, candidate) == shard) {
                return candidate;
            }
        }
    }

    private static long count(DataSource ds, String sql) throws SQLException {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static void awaitTrue(BooleanSupplier condition, String what) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            Thread.onSpinWait();
            Thread.yield();
        }
    }


    /** An engine on its own database, with a tester; manual ones only run tasks inside {@code drain}. */
    private record Node(EmbeddedVardePostgres.TestDatabase db, Varde varde, VardeTester tester) implements AutoCloseable {
        static Node start(boolean manual, TenantTopic handler) {
            EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
            Varde varde = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .heartbeatInterval(Duration.ofMillis(200))
                .nodeLease(Duration.ofSeconds(2))
                .handler(handler)
                .build();
            VardeTester tester = VardeTester.of(varde);
            if (manual) {
                tester.setManualProcessing(true);
            }
            varde.start();
            return new Node(db, varde, tester);
        }

        DataSource dataSource() {
            return db.dataSource();
        }

        @Override
        public void close() {
            try {
                varde.close();
            } finally {
                db.close();
            }
        }
    }

    @Test
    void optionsAreValidated() {
        assertThatThrownBy(() -> TopicOptions.builder().ordering(Ordering.SINGULAR).maxConcurrencyPerKey(2).build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("FAIR");
        assertThatThrownBy(() -> TopicOptions.builder().ordering(Ordering.FAIR).maxConcurrencyPerKey(0).build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining(">= 1");
        assertThatThrownBy(() -> TaskDraft.builder(TenantTopic.class, "a").fairnessKey(" "))
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(TopicOptions.builder().ordering(Ordering.FAIR).maxConcurrencyPerKey(3).build()
            .toBuilder().build().maxConcurrencyPerKey()).isEqualTo(3);
        assertThat(Ordering.fromCode((short) 2)).isEqualTo(Ordering.FAIR);
    }

    /** The noisy neighbour: 5000 queued tasks of one tenant do not hold back a tenant with one task. */
    @Test
    void aTenantWithOneTaskRunsAheadOfAnotherTenantsBacklog() throws Exception {
        List<String> handled = new CopyOnWriteArrayList<>();
        try (Node node = Node.start(true, new TenantTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.FAIR).concurrency(4).batchSize(4);
            }

            @Override
            public Decision handle(Task<String> t) {
                handled.add(t.payload());
                return Decision.success();
            }
        })) {
            Varde varde = node.varde();
            DataSource ds = node.dataSource();
            String sameShard = keyOnSameShard(ds, "heavy");
            varde.pushAll(tasks("heavy", 5000));
            varde.push(task("light-other", "light-other"));
            varde.push(task("same-shard", sameShard));

            assertThat(count(ds, "SELECT count(DISTINCT lane_shard) FROM varde.run_queue WHERE fairness_key = 'heavy'"))
                .isEqualTo(1);
            node.tester().drain(TenantTopic.class, Duration.ofMinutes(2));

            assertThat(handled).hasSize(5002);
            // Each claim takes at most one heavy task per idle key ahead of them: both light tenants run in the
            // first claim (4 tasks), not after 5000 heavy ones
            assertThat(handled.indexOf(sameShard)).isLessThan(4);
            assertThat(handled.indexOf("light-other")).isLessThan(4);
        }
    }

    /** A capped key runs at most that many tasks at once while other keys keep flowing past it. */
    @Test
    void theLimitHoldsForABusyKeyWhileOtherKeysFlow() throws Exception {
        AtomicInteger heavyRunning = new AtomicInteger();
        AtomicInteger heavyMax = new AtomicInteger();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch lightDone = new CountDownLatch(40);
        try (Node node = Node.start(false, new TenantTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.FAIR).maxConcurrencyPerKey(2).concurrency(8).batchSize(4);
            }

            @Override
            public Decision handle(Task<String> t) {
                return runTenant(t, heavyRunning, heavyMax, release, lightDone);
            }
        })) {
            Varde varde = node.varde();
            varde.pushAll(tasks("heavy", 60));
            for (int i = 0; i < 40; i++) {
                varde.push(task("light-" + i, "light-" + i));
            }

            assertThat(lightDone.await(WAIT.toSeconds(), TimeUnit.SECONDS)).isTrue();
            awaitTrue(() -> heavyRunning.get() == 2, "two heavy tasks running");
            // 40 light tasks went through 8 workers while heavy tasks waited: every one of those claims saw them
            assertThat(heavyMax.get()).isEqualTo(2);
            assertThat(varde.admin().stats(TENANTS).ready()).isEqualTo(58);

            release.countDown();
            node.tester().drain(TenantTopic.class, Duration.ofMinutes(1));
            assertThat(heavyMax.get()).isEqualTo(2);
            assertThat(varde.admin().stats(TENANTS).ready()).isZero();
        } finally {
            release.countDown();
        }
    }

    /** Two nodes lease different shards, but a key lives on one shard, so its limit holds cluster-wide. */
    @Test
    void theLimitHoldsAcrossNodes() throws Exception {
        AtomicInteger heavyRunning = new AtomicInteger();
        AtomicInteger heavyMax = new AtomicInteger();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch lightDone = new CountDownLatch(60);
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource pool1 = db.newPool(8);
             HikariDataSource pool2 = db.newPool(8)) {
            List<Varde> nodes = new ArrayList<>();
            try {
                for (HikariDataSource pool : List.of(pool1, pool2)) {
                    Varde node = Varde.builder(pool)
                        .nodeName("fair-node-" + nodes.size())
                        .migrateSchema(false)
                        .handler(new TenantTopic() {
                            @Override
                            public void configure(TopicOptions.Builder o) {
                                o.ordering(Ordering.FAIR).maxConcurrencyPerKey(3).concurrency(8).batchSize(4);
                            }

                            @Override
                            public Decision handle(Task<String> t) {
                                return runTenant(t, heavyRunning, heavyMax, release, lightDone);
                            }
                        })
                        .build();
                    node.start();
                    nodes.add(node);
                }
                Varde varde = nodes.getFirst();
                varde.pushAll(tasks("heavy", 80));
                for (int i = 0; i < 60; i++) {
                    nodes.get(i % 2).push(task("light-" + i, "light-" + i));
                }

                assertThat(lightDone.await(WAIT.toSeconds(), TimeUnit.SECONDS)).isTrue();
                awaitTrue(() -> heavyRunning.get() == 3, "three heavy tasks running");
                assertThat(heavyMax.get()).isEqualTo(3);

                release.countDown();
                VardeTester.of(nodes.toArray(Varde[]::new)).drain(TenantTopic.class, Duration.ofMinutes(1));
                assertThat(heavyMax.get()).isEqualTo(3);
                assertThat(varde.admin().stats(TENANTS).ready()).isZero();
            } finally {
                release.countDown();
                for (Varde node : nodes) {
                    node.close();
                }
            }
        }
    }

    private static Decision runTenant(
        Task<String> t, AtomicInteger heavyRunning, AtomicInteger heavyMax, CountDownLatch release,
        CountDownLatch lightDone
    ) {
        if (!"heavy".equals(t.payload())) {
            lightDone.countDown();
            return Decision.success();
        }
        int now = heavyRunning.incrementAndGet();
        heavyMax.accumulateAndGet(now, Math::max);
        try {
            if (!release.await(WAIT.toSeconds(), TimeUnit.SECONDS)) {
                throw new IllegalStateException("never released");
            }
            return Decision.success();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Decision.retry(e);
        } finally {
            heavyRunning.decrementAndGet();
        }
    }

    /** {@code maxConcurrencyPerKey} is a stored setting: same version must agree, a higher one upgrades it. */
    @Test
    void theLimitIsAStoredSettingGuardedBySettingsVersion() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource pool = db.newPool(4)) {
            Varde first = fairNode(pool, "v0", 1, 0);
            first.start();
            first.close();

            Varde conflicting = fairNode(pool, "v0-conflict", 2, 0);
            try {
                assertThatThrownBy(conflicting::start).hasStackTraceContaining("max_concurrency_per_key");
            } finally {
                conflicting.close();
            }

            Varde upgraded = fairNode(pool, "v1", 2, 1);
            upgraded.start();
            try {
                assertThat(count(db.dataSource(),
                    "SELECT max_concurrency_per_key FROM varde.topic WHERE name = '" + TENANTS + "'")).isEqualTo(2);
                Varde older = fairNode(pool, "v0-old", 1, 0);
                older.start();
                try {
                    VardeHealth health = older.health();
                    assertThat(health.status()).isEqualTo(VardeHealth.Status.DEGRADED);
                    assertThat(health.topicConfigDrifts())
                        .anySatisfy(s -> assertThat(s).contains("max_concurrency_per_key").contains("local=1")
                            .contains("db=2"));
                } finally {
                    older.close();
                }
            } finally {
                upgraded.close();
            }
        }
    }

    private static Varde fairNode(DataSource ds, String name, int maxPerKey, int settingsVersion) {
        return Varde.builder(ds)
            .nodeName(name)
            .migrateSchema(false)
            .listenNotifications(false)
            .processingEnabled(false)
            .handler(new TenantTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.ordering(Ordering.FAIR).maxConcurrencyPerKey(maxPerKey).settingsVersion(settingsVersion);
                }

                @Override
                public Decision handle(Task<String> t) {
                    return Decision.success();
                }
            })
            .build();
    }

    /** Changing a topic's ordering moves its queued tasks to the new ordering's lanes, and they all still run. */
    @Test
    void switchingOrderingRealignsQueuedTasks() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource pool = db.newPool(4)) {
            DataSource ds = db.dataSource();
            List<String> handled = new CopyOnWriteArrayList<>();

            Varde fifo = orderingNode(pool, Ordering.FIFO, 0, handled, false);
            fifo.start();
            try {
                fifo.pushAll(tasks("t1", 5));
                fifo.push(task("solo", "t2"));
            } finally {
                fifo.close();
            }
            assertThat(count(ds, "SELECT count(*) FROM varde.run_queue WHERE fairness_key IS NULL AND lane_shard IS NULL"))
                .isEqualTo(6);

            Varde fair = orderingNode(pool, Ordering.FAIR, 1, handled, false);
            fair.start();
            fair.close();
            assertThat(count(ds, "SELECT count(*) FROM varde.run_queue WHERE fairness_key IS NOT NULL")).isEqualTo(6);
            assertThat(count(ds, "SELECT count(*) FROM varde.run_queue WHERE fairness_key = 't1'")).isEqualTo(5);

            Varde singular = orderingNode(pool, Ordering.SINGULAR, 2, handled, false);
            singular.start();
            singular.close();
            assertThat(count(ds, "SELECT count(*) FROM varde.run_queue WHERE fairness_key IS NULL"
                + " AND lane_shard = hashtext(identifier) & 63")).isEqualTo(6);

            Varde backToFair = orderingNode(pool, Ordering.FAIR, 3, handled, true);
            backToFair.start();
            try {
                // The pushed fairness key outlives the switch through SINGULAR
                assertThat(count(ds, "SELECT count(*) FROM varde.run_queue WHERE fairness_key = 't1'")).isEqualTo(5);
                VardeTester.of(backToFair).drain(TenantTopic.class);
                assertThat(handled).hasSize(6);
            } finally {
                backToFair.close();
            }
        }
    }

    private static Varde orderingNode(
        DataSource ds, Ordering ordering, int settingsVersion, List<String> handled, boolean process
    ) {
        return Varde.builder(ds)
            .nodeName("ordering-" + settingsVersion)
            .migrateSchema(false)
            .listenNotifications(false)
            .processingEnabled(process)
            .handler(new TenantTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.ordering(ordering).settingsVersion(settingsVersion);
                }

                @Override
                public Decision handle(Task<String> t) {
                    handled.add(t.identifier());
                    return Decision.success();
                }
            })
            .build();
    }

    /** A revived dead letter goes back under the fairness key it was pushed with. */
    @Test
    void aRevivedTaskKeepsItsFairnessKey() throws Exception {
        AtomicBoolean fail = new AtomicBoolean(true);
        List<String> handled = new CopyOnWriteArrayList<>();
        try (Node node = Node.start(true, new TenantTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.FAIR).retryPolicy(RetryPolicy.none());
            }

            @Override
            public Decision handle(Task<String> t) {
                if (fail.get()) {
                    return Decision.deadLetter(new IllegalStateException("first attempt"));
                }
                handled.add(t.identifier());
                return Decision.success();
            }
        })) {
            Varde varde = node.varde();
            varde.push(task("order-1", "tenant-a"));
            node.tester().drain(TenantTopic.class);
            VardeAdmin admin = varde.admin();
            assertThat(admin.stats(TENANTS).deadLetter()).isEqualTo(1);

            fail.set(false);
            assertThat(admin.reviveDeadLetters(VardeAdmin.Selector.builder(TenantTopic.class).limit(10).build())).isEqualTo(1);
            assertThat(count(node.dataSource(),
                "SELECT count(*) FROM varde.run_queue WHERE fairness_key = 'tenant-a'"
                    + " AND lane_shard = hashtext('tenant-a') & 63")).isEqualTo(1);
            node.tester().drain(TenantTopic.class);
            assertThat(handled).containsExactly("order-1");
        }
    }

    /**
     * When the first {@code keys_per_shard} keys after the FAIR cursor on a shard are all at
     * {@code maxConcurrencyPerKey} with queued follow-ups, the cursor must still advance past them so idle keys
     * later on the same shard are not starved.
     */
    @Test
    void saturatedKeysAheadOfCursorDoNotStarveIdleKeysOnSameShard() throws Exception {
        CountDownLatch saturatedStarted = new CountDownLatch(4);
        CountDownLatch releaseSaturated = new CountDownLatch(1);
        CountDownLatch idleRan = new CountDownLatch(1);

        try (Node node = Node.start(false, new TenantTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.ordering(Ordering.FAIR).maxConcurrencyPerKey(1).concurrency(8).batchSize(2);
            }

            @Override
            public Decision handle(Task<String> t) throws Exception {
                if ("idle-task".equals(t.identifier())) {
                    idleRan.countDown();
                    return Decision.success();
                }
                saturatedStarted.countDown();
                releaseSaturated.await(30, TimeUnit.SECONDS);
                return Decision.success();
            }
        })) {
            // Find 5 keys that hash to the same shard (0), sorted ascending so the first 4 precede the 5th
            List<String> sameShard = new ArrayList<>();
            try (Connection c = node.dataSource().getConnection();
                 PreparedStatement ps = c.prepareStatement(
                     "SELECT k FROM generate_series(1, 2000) AS g(i),"
                         + " LATERAL (SELECT 'k-' || lpad(g.i::text, 4, '0')) AS s(k)"
                         + " WHERE (hashtext(k) & 63) = 0 ORDER BY k LIMIT 5");
                 ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    sameShard.add(rs.getString(1));
                }
            }
            assertThat(sameShard).hasSize(5);

            Varde varde = node.varde();
            // Push 2 tasks for each of the first 4 keys: 1 runs (saturating maxConcurrencyPerKey=1), 1 stays READY
            List<TaskDraft<String>> saturated = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                saturated.add(task("sat-" + i + "-a", sameShard.get(i)));
                saturated.add(task("sat-" + i + "-b", sameShard.get(i)));
            }
            varde.pushAll(saturated);
            assertThat(saturatedStarted.await(15, TimeUnit.SECONDS)).isTrue();

            // Now push a task for the 5th key on the same shard; it must run while the first 4 are still blocked
            varde.push(task("idle-task", sameShard.get(4)));
            assertThat(idleRan.await(15, TimeUnit.SECONDS)).isTrue();

            releaseSaturated.countDown();
            node.tester().awaitIdle();
        }
    }
}
