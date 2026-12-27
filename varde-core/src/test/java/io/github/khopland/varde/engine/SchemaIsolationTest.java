package io.github.khopland.varde.engine;


import io.github.khopland.varde.TopicRef;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.SchemaMigrator;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** I3: engines in different schemas of one database share no tables, locks or wake-ups. */
class SchemaIsolationTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:postgresql://localhost:" + pg.getPort() + "/postgres");
        cfg.setUsername("postgres");
        cfg.setPassword("");
        cfg.setMaximumPoolSize(16);
        ds = new HikariDataSource(cfg);
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (ds != null) {
            ds.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    @Test
    void renderingRewritesTablesLiteralsLocksAndLeavesTheDefaultAlone() {
        String sql = "SELECT nextval('varde.task_id_seq'), pg_try_advisory_xact_lock(1001, ? | 3), "
            + "pg_advisory_xact_lock(1003, 4) FROM varde.run_queue q JOIN pg_namespace n ON n.nspname = 'varde' "
            + "WHERE q.identifier = 'my.varde.key'";
        assertThat(SqlSchema.DEFAULT.render(sql)).isSameAs(sql);

        SqlSchema tenant = SqlSchema.of("tenant_a");
        String out = tenant.render(sql);
        assertThat(out)
            .contains("nextval('tenant_a.task_id_seq')", "FROM tenant_a.run_queue", "n.nspname = 'tenant_a'",
                "pg_try_advisory_xact_lock(" + tenant.lockClass(1001) + ",",
                "pg_advisory_xact_lock(" + tenant.lockClass(1003) + ",", "'my.varde.key'")
            .doesNotContain("varde.run_queue");
        assertThat(tenant.lockClass(1003)).isNotEqualTo(1003).isPositive();
        assertThat(SqlSchema.of("tenant_b").lockClass(1003)).isNotEqualTo(tenant.lockClass(1003));
        assertThat(tenant.notifyChannel()).isEqualTo("tenant_a_ready");
        assertThat(tenant.render(sql)).isSameAs(out);

        assertThat(SchemaMigrator.script("tenant_a").getFirst())
            .contains("CREATE SCHEMA tenant_a;", "nspname = 'tenant_a'")
            .doesNotContain("varde.");
        assertThatThrownBy(() -> SqlSchema.of("Bad-Name")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SqlSchema.of("pg_temp")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SqlSchema.of("order")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void proxyBackedDataSourceAndRewrappingTargetTheConfiguredSchema() throws Exception {
        // Simulates Spring's TransactionAwareDataSourceProxy / LazyConnectionDataSourceProxy, which return JDK Proxy Connections
        DataSource proxyDs = (DataSource) Proxy.newProxyInstance(
            DataSource.class.getClassLoader(),
            new Class<?>[] {DataSource.class},
            (p, method, args) -> {
                try {
                    Object res = method.invoke(ds, args);
                    if (res instanceof Connection c) {
                        return Proxy.newProxyInstance(
                            Connection.class.getClassLoader(),
                            new Class<?>[] {Connection.class},
                            (cp, cm, cargs) -> {
                                try {
                                    return cm.invoke(c, cargs);
                                } catch (InvocationTargetException e) {
                                    throw e.getCause();
                                }
                            });
                    }
                    return res;
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            });

        SqlSchema proxySchema = SqlSchema.of("iso_proxy_ds");
        DataSource wrappedA = proxySchema.wrap(proxyDs);
        try (Connection c = wrappedA.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT 'varde'");
             ResultSet rs = ps.executeQuery()) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("iso_proxy_ds");
        }

        // Re-wrapping for a different schema or back to DEFAULT must switch schemas rather than sticking to the first one
        DataSource wrappedB = SqlSchema.of("iso_rewrapped").wrap(wrappedA);
        try (Connection c = wrappedB.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT 'varde'");
             ResultSet rs = ps.executeQuery()) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("iso_rewrapped");
        }

        DataSource unwrapped = SqlSchema.DEFAULT.wrap(wrappedA);
        try (Connection c = unwrapped.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT 'varde'");
             ResultSet rs = ps.executeQuery()) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("varde");
        }
    }

    static final TopicRef<String> ISO_HOOK = TopicRef.of("iso-hook", String.class);
    static final TopicRef<String> ISO_RESTRICTED = TopicRef.of("iso-restricted", String.class);
    static final TopicRef<String> ISO_FIFO = TopicRef.of("iso-fifo", String.class);
    static final TopicRef<String> ISO_SINGULAR = TopicRef.of("iso-singular", String.class);
    static final TopicRef<String> ISO_DONE = TopicRef.of("iso-done", String.class);

    @Test
    void commitHookReceivesUnwrappedConnectionSoUserSqlIsNotRewritten() {
        AtomicReference<String> hookLiteral = new AtomicReference<>();
        class HookHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return ISO_HOOK; }
            @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)); }
            @Override public Decision handle(Task<String> task) {
                task.onCommit(conn -> {
                    try (PreparedStatement ps = conn.prepareStatement("SELECT 'varde'");
                         ResultSet rs = ps.executeQuery()) {
                        rs.next();
                        hookLiteral.set(rs.getString(1));
                    }
                });
                return Decision.success();
            }
        }
        try (Varde varde = Varde.builder(ds)
                .schema("iso_commit_hook")
                .nodeName("iso-hook-node")
                .handler(new HookHandler())
                .build()) {
            varde.start();
            varde.push(ISO_HOOK, "k1", "hello");
            await(() -> hookLiteral.get() != null);
            assertThat(hookLiteral.get()).isEqualTo("varde");
        }
    }

    @Test
    void migratesIntoPreExistingSchemaWithoutDatabaseCreatePrivilege() throws Exception {
        try (Connection c = ds.getConnection(); Statement st = c.createStatement()) {
            st.execute("CREATE SCHEMA iso_precreated");
            st.execute("CREATE ROLE varde_restricted LOGIN PASSWORD 'secret'");
            st.execute("REVOKE CREATE ON DATABASE postgres FROM PUBLIC");
            st.execute("REVOKE CREATE ON DATABASE postgres FROM varde_restricted");
            st.execute("GRANT CONNECT ON DATABASE postgres TO varde_restricted");
            st.execute("GRANT USAGE, CREATE ON SCHEMA iso_precreated TO varde_restricted");
        }
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:postgresql://localhost:" + pg.getPort() + "/postgres");
        cfg.setUsername("varde_restricted");
        cfg.setPassword("secret");
        cfg.setMaximumPoolSize(4);
        List<String> seen = new CopyOnWriteArrayList<>();
        class RestrictedHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return ISO_RESTRICTED; }
            @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)); }
            @Override public Decision handle(Task<String> task) { return record(seen, task.topic(), task.payload()); }
        }
        try (HikariDataSource restrictedDs = new HikariDataSource(cfg);
             Varde varde = Varde.builder(restrictedDs)
                 .schema("iso_precreated")
                 .migrateSchema(true)
                 .nodeName("iso-restricted-node")
                 .handler(new RestrictedHandler())
                 .build()) {
            varde.start();
            varde.push(ISO_RESTRICTED, "k1", "ok");
            await(() -> seen.size() == 1);
            assertThat(seen).containsExactly("iso-restricted:ok");
        }
    }

    @Test
    void twoSchemasInOneDatabaseRunSideBySideWithoutSeeingEachOther() {
        List<String> seenA = new CopyOnWriteArrayList<>();
        List<String> seenB = new CopyOnWriteArrayList<>();
        try (Varde a = engine("iso_tenant_a", seenA);
             Varde b = engine("iso_tenant_b", seenB)) {
            a.start();
            b.start();
            for (int i = 0; i < 20; i++) {
                a.push(ISO_FIFO, "a-" + i, "a");
                b.push(ISO_FIFO, "b-" + i, "b");
                a.push(ISO_SINGULAR, "k" + (i % 3), "a");
                b.push(ISO_SINGULAR, "k" + (i % 3), "b");
            }
            a.push(ISO_DONE, "cb", "a");

            await(() -> seenA.size() == 41 && seenB.size() == 40);
            assertThat(seenA).allMatch(s -> s.endsWith(":a"));
            assertThat(seenB).allMatch(s -> s.endsWith(":b"));
            assertThat(seenA).contains("iso-done:a");
            assertThat(a.schema()).isEqualTo("iso_tenant_a");

            // The handler records before the engine commits the outcome row, so wait for the commits.
            await(() -> count("SELECT count(*) FROM iso_tenant_a.task_outcome") >= 41
                && count("SELECT count(*) FROM iso_tenant_b.task_outcome") >= 40);
            assertThat(count("SELECT count(*) FROM iso_tenant_a.task_outcome")).isEqualTo(41);
            assertThat(count("SELECT count(*) FROM iso_tenant_b.task_outcome")).isEqualTo(40);
            assertThat(count("SELECT count(*) FROM pg_namespace WHERE nspname = 'varde'")).isZero();
        }
    }

    private static Varde engine(String schema, List<String> seen) {
        Retention keepAll = Retention.allOutcomes(Duration.ofDays(7));
        class FifoHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return ISO_FIFO; }
            @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)).retention(keepAll); }
            @Override public Decision handle(Task<String> t) { return record(seen, t.topic(), t.payload()); }
        }
        class SingularHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return ISO_SINGULAR; }
            @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)).ordering(Ordering.SINGULAR).retention(keepAll); }
            @Override public Decision handle(Task<String> t) { return record(seen, t.topic(), t.payload()); }
        }
        class DoneHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return ISO_DONE; }
            @Override public void configure(TopicOptions.Builder o) { o.pollInterval(Duration.ofMillis(20)).retention(keepAll); }
            @Override public Decision handle(Task<String> t) { return record(seen, t.topic(), t.payload()); }
        }
        return Varde.builder(ds)
            .schema(schema)
            .nodeName(schema + "-node")
            .handler(new FifoHandler())
            .handler(new SingularHandler())
            .handler(new DoneHandler())
            .build();
    }

    private static Decision record(List<String> seen, String topic, String payload) {
        seen.add(topic + ":" + payload);
        return Decision.success();
    }

    private static long count(String sql) {
        try (Connection c = ds.getConnection(); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Condition not met within 20s");
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
