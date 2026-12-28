package io.github.khopland.varde.junit;

import io.github.khopland.varde.SchemaMigrator;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;


import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.jspecify.annotations.Nullable;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * Shared embedded Postgres server (one per JVM) with a pre-migrated Varde template database.
 * Each test gets a fresh cloned database in milliseconds with zero Docker dependency.
 *
 * <p>The server is shared also with copies of this class in other class loaders, of which Quarkus has a new one for each
 * application it starts in a test run. They find it through a system property.
 */
public final class EmbeddedVardePostgres {

    private static final String SHARED_PORT = "varde.junit.embedded-postgres.port";
    private static final String SHARED_TEMPLATE = "varde.junit.embedded-postgres.template";

    /** Names the databases of this copy of the class. */
    private static final String PREFIX = "varde_t_" + ProcessHandle.current().pid() + "_"
        + Long.toUnsignedString(System.nanoTime(), Character.MAX_RADIX) + "_";
    private static final AtomicInteger DB_SEQ = new AtomicInteger();
    private static final Set<HikariDataSource> OPEN_POOLS = ConcurrentHashMap.newKeySet();
    private static volatile @Nullable Server server;
    private static volatile @Nullable String templateDb;

    private EmbeddedVardePostgres() {}

    public static TestDatabase createDatabase() {
        Server s = ensureServer();
        String tpl = ensureTemplate(s);
        String name = PREFIX + DB_SEQ.incrementAndGet();
        try (Connection conn = s.adminConnection(); Statement stmt = conn.createStatement()) {
            for (int attempt = 1; ; attempt++) {
                stmt.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '" + tpl + "' AND pid <> pg_backend_pid()");
                try {
                    // The default strategy writes every page of the template to the WAL, which takes twice as long
                    stmt.execute("CREATE DATABASE " + name + " TEMPLATE " + tpl + " STRATEGY FILE_COPY");
                    return new TestDatabase(s, name);
                } catch (SQLException e) {
                    if (!"55006".equals(e.getSQLState()) || attempt == 50) {
                        throw e;
                    }
                    Thread.sleep(20);
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to clone Varde template database " + name, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while cloning test database", e);
        }
    }

    private static Server ensureServer() {
        Server s = server;
        if (s == null) {
            synchronized (System.getProperties()) { // the only lock that all copies of this class have in common
                s = server;
                if (s == null) {
                    Integer port = Integer.getInteger(SHARED_PORT);
                    s = port != null ? new Server("localhost", port) : startEmbedded();
                    System.setProperty(SHARED_PORT, Integer.toString(s.port()));
                    server = s;
                }
            }
        }
        return s;
    }

    private static String ensureTemplate(Server s) {
        String tpl = templateDb;
        if (tpl == null) {
            synchronized (System.getProperties()) {
                tpl = templateDb != null ? templateDb : System.getProperty(SHARED_TEMPLATE);
                if (tpl == null) {
                    String name = "varde_tpl_" + ProcessHandle.current().pid();
                    try (Connection conn = s.adminConnection(); Statement stmt = conn.createStatement()) {
                        stmt.execute("CREATE DATABASE " + name);
                    } catch (SQLException e) {
                        throw new IllegalStateException("Failed to create template DB", e);
                    }
                    HikariDataSource ds = s.newPool(name, 4);
                    try {
                        SchemaMigrator.migrate(ds);
                    } finally {
                        OPEN_POOLS.remove(ds);
                        ds.close();
                    }
                    System.setProperty(SHARED_TEMPLATE, name);
                    tpl = name;
                }
                templateDb = tpl;
            }
        }
        return tpl;
    }

    private static Server startEmbedded() {
        try {
            EmbeddedPostgres pg = start(0);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                // Close tracked pools first so threads blocked in Hikari getConnection() fail immediately
                // instead of retrying against the stopped postmaster until Surefire's 30s exit timeout.
                for (HikariDataSource pool : OPEN_POOLS) {
                    try {
                        pool.close();
                    } catch (RuntimeException ignored) {
                        // JVM shutting down
                    }
                }
                OPEN_POOLS.clear();
                try {
                    pg.close();
                } catch (IOException ignored) {
                    // JVM shutting down
                }
            }, "varde-embedded-pg-shutdown"));
            return new Server("localhost", pg.getPort());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to start embedded Postgres", e);
        }
    }

    /**
     * Starts a server on this port, or on any with 0. The port is looked for before the server takes it, so another process may
     * be faster. Then the embedded Postgres connects to whatever listens there and says that it has started, even if that is the
     * server of another test run, which soon stops. So this asks the server for its name, and otherwise tries another port.
     */
    static EmbeddedPostgres start(int port) throws IOException {
        for (int attempt = 1; ; attempt++) {
            String name = "varde-" + UUID.randomUUID();
            IOException failure;
            try {
                EmbeddedPostgres pg = EmbeddedPostgres.builder()
                    .setPort(attempt == 1 ? port : 0)
                    .setServerConfig("cluster_name", name)
                    .setServerConfig("max_connections", "300")
                    .setServerConfig("fsync", "off")
                    .setServerConfig("synchronous_commit", "off")
                    .setServerConfig("full_page_writes", "off")
                    .setConnectConfig("socketTimeout", "5") // what listens there may not be Postgres, and never answer
                    .start();
                if (isNamed(pg, name)) {
                    return pg;
                }
                failure = new IOException("Another server listens on port " + pg.getPort());
                pg.close();
            } catch (IOException e) {
                failure = e;
            }
            if (attempt == 3) {
                throw failure;
            }
        }
    }

    private static boolean isNamed(EmbeddedPostgres pg, String name) {
        try (Connection conn = pg.getPostgresDatabase().getConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SHOW cluster_name")) {
            return rs.next() && name.equals(rs.getString(1));
        } catch (SQLException e) {
            return false; // it may have stopped since
        }
    }

    /** Lets the test kit see what tasks do with their connections. */
    private static final class Pool extends HikariDataSource {
        Pool(HikariConfig config) {
            super(config);
        }

        @Override
        public Connection getConnection() throws SQLException {
            return JdbcObserver.forTasks(super.getConnection());
        }
    }

    private record Server(String host, int port) {
        String jdbcUrl(String db) {
            return "jdbc:postgresql://" + host + ":" + port + "/" + db;
        }

        Connection adminConnection() throws SQLException {
            PGSimpleDataSource admin = new PGSimpleDataSource(); // DriverManager looks for drivers in the first class loader only
            admin.setUrl(jdbcUrl("postgres"));
            return admin.getConnection("postgres", "");
        }

        HikariDataSource newPool(String db, int maxPoolSize) {
            HikariConfig cfg = new HikariConfig();
            long jitterMs = JdbcJitter.configuredMaxJitterMs();
            if (jitterMs > 0) {
                cfg.setDataSource(JdbcJitter.pgDataSource(host, port, db, jitterMs, JdbcJitter.configuredSeed()));
            } else {
                cfg.setDriverClassName("org.postgresql.Driver");
                cfg.setJdbcUrl(jdbcUrl(db));
                cfg.setUsername("postgres");
                cfg.setPassword("");
            }
            cfg.setMaximumPoolSize(maxPoolSize);
            cfg.setMinimumIdle(Math.min(2, maxPoolSize));
            cfg.setConnectionTimeout(5_000);
            cfg.setPoolName("varde-test-" + db);
            HikariDataSource ds = new Pool(cfg);
            OPEN_POOLS.add(ds);
            return ds;
        }
    }

    public static final class TestDatabase implements AutoCloseable {
        private final Server server;
        private final String name;
        private final HikariDataSource dataSource;
        private final Set<HikariDataSource> extraPools = ConcurrentHashMap.newKeySet();

        private TestDatabase(Server server, String name) {
            this.server = server;
            this.name = name;
            // Above Varde's default maxDbInFlight (16) so test workers do not queue on the pool
            this.dataSource = server.newPool(name, 20);
        }

        public String name() {
            return name;
        }

        public HikariDataSource dataSource() {
            return dataSource;
        }

        public HikariDataSource newPool(int maxPoolSize) {
            HikariDataSource pool = server.newPool(name, maxPoolSize);
            extraPools.add(pool);
            return pool;
        }

        @Override
        public void close() {
            for (HikariDataSource pool : extraPools) {
                OPEN_POOLS.remove(pool);
                try {
                    pool.close();
                } catch (RuntimeException ignored) {
                    // Best effort cleanup
                }
            }
            extraPools.clear();
            OPEN_POOLS.remove(dataSource);
            dataSource.close();
            try (Connection conn = server.adminConnection(); Statement stmt = conn.createStatement()) {
                stmt.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '" + name + "' AND pid <> pg_backend_pid()");
                stmt.execute("DROP DATABASE IF EXISTS " + name);
            } catch (SQLException ignored) {
                // Best effort cleanup
            }
        }
    }
}
