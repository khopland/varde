package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import io.agroal.api.AgroalDataSource;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.agroal.api.security.NamePrincipal;
import io.agroal.api.security.SimplePassword;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

/** What the engine puts around a data source, and what it finds out about one. */
class WrappedJdbcTest {

    private static final SqlSchema OTHER = SqlSchema.of("other");
    private static HikariDataSource ds;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(2);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    @Test
    void everyWayToRunSqlUsesTheOtherSchema() throws SQLException {
        try (Connection conn = SchemaJdbc.wrap(ds, OTHER).getConnection(); Statement st = conn.createStatement()) {
            String sql = "SELECT 'varde.x'";
            try (PreparedStatement ps = conn.prepareStatement(sql); var rows = ps.executeQuery()) {
                rows.next();
                assertThat(rows.getString(1)).isEqualTo("other.x");
            }
            assertThat(conn.nativeSQL(sql)).isEqualTo("SELECT 'other.x'");
            conn.setAutoCommit(false);
            assertThat(conn.setSavepoint("varde.x").getSavepointName()).as("not SQL").isEqualTo("varde.x");
            conn.rollback();
            conn.setAutoCommit(true);
            assertThat(conn.prepareCall(sql).toString()).contains("other.x");
            try (var rows = st.executeQuery(sql)) {
                rows.next();
                assertThat(rows.getString(1)).isEqualTo("other.x");
            }
            assertThatThrownBy(() -> st.execute("SELECT * FROM varde.nothing")).hasMessageContaining("other.nothing");
            assertThatThrownBy(() -> st.executeUpdate("DELETE FROM varde.nothing")).hasMessageContaining("other.nothing");
            assertThatThrownBy(() -> st.executeLargeUpdate("DELETE FROM varde.nothing")).hasMessageContaining("other.nothing");
            st.addBatch("DELETE FROM varde.nothing");
            assertThatThrownBy(st::executeBatch).hasMessageContaining("other.nothing");
        }
    }

    @Test
    void isWrappedOnceAndOnlyForAnotherSchema() throws SQLException {
        DataSource wrapped = SchemaJdbc.wrap(ds, OTHER);
        assertThat(SchemaJdbc.wrap(ds, SqlSchema.DEFAULT)).isSameAs(ds);
        assertThat(SchemaJdbc.wrap(wrapped, OTHER)).isSameAs(wrapped);
        assertThat(SchemaJdbc.wrap(wrapped, SqlSchema.DEFAULT)).isSameAs(ds);
        assertThat(SchemaJdbc.wrap(wrapped, SqlSchema.of("third"))).isNotSameAs(wrapped);
        try (Connection conn = ds.getConnection()) {
            Connection inOther = SchemaJdbc.wrap(conn, OTHER);
            assertThat(SchemaJdbc.wrap(conn, SqlSchema.DEFAULT)).isSameAs(conn);
            assertThat(SchemaJdbc.wrap(inOther, OTHER)).isSameAs(inOther);
            assertThat(SchemaJdbc.wrap(inOther, SqlSchema.DEFAULT)).isSameAs(conn);
            Connection inThird = SchemaJdbc.wrap(inOther, SqlSchema.of("third"));
            assertThat(inThird.nativeSQL("varde.x")).isEqualTo("third.x");
            assertThat(SchemaJdbc.unwrap(inThird)).isSameAs(conn);
            assertThat(SchemaJdbc.unwrap(conn)).isSameAs(conn);
        }
    }

    @Test
    void aWrapperEqualsOnlyItself() {
        for (DataSource wrapped : List.of(SchemaJdbc.wrap(ds, OTHER), QueryTimeouts.wrap(ds, Duration.ofSeconds(1)))) {
            assertThat(wrapped.equals(wrapped)).isTrue();
            assertThat(wrapped.equals(ds)).isFalse();
            assertThat(wrapped.hashCode()).isEqualTo(System.identityHashCode(wrapped));
            assertThat(wrapped.toString()).isEqualTo(ds.toString());
        }
    }

    @Test
    void aFailureComesThroughAsItIs() throws SQLException {
        try (Connection conn = ds.getConnection()) {
            assertThatThrownBy(() -> SchemaJdbc.wrap(conn, OTHER).prepareStatement("SELECT 1").executeUpdate()).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> SchemaJdbc.wrap(conn, OTHER).setSavepoint()).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> QueryTimeouts.wrap(conn, Duration.ofSeconds(1)).setSavepoint()).isInstanceOf(SQLException.class);
        }
    }

    @Test
    void everyStatementGetsTheTimeout() throws SQLException {
        try (Connection conn = QueryTimeouts.wrap(ds, Duration.ofMillis(1_001)).getConnection()) {
            assertThat(conn.createStatement().getQueryTimeout()).isEqualTo(2);
            assertThat(conn.prepareStatement("SELECT 1").getQueryTimeout()).isEqualTo(2);
            assertThat(conn.prepareCall("SELECT 1").getQueryTimeout()).isEqualTo(2);
            assertThat(conn.unwrap(Connection.class).createStatement().getQueryTimeout()).as("as the driver has it").isZero();
            assertThat(QueryTimeouts.wrap(conn, Duration.ofMillis(1)).createStatement().getQueryTimeout()).isEqualTo(1);
        }
        for (Duration none : List.of(Duration.ZERO, Duration.ofSeconds(-1))) {
            assertThatThrownBy(() -> QueryTimeouts.wrap(ds, none)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void aPoolWithoutASizeIsNotOneThatIsFull() {
        for (int none : new int[] {-1, 0}) {
            try (HikariDataSource pool = new HikariDataSource() {
                @Override
                public int getMaximumPoolSize() {
                    return none;
                }
            }) {
                assertThat(PoolInfo.maximumSize(pool)).isEmpty();
            }
        }
    }

    @Test
    void knowsAPoolAlsoInsideAWrapper() {
        try (HikariDataSource pool = new HikariDataSource()) {
            pool.setMaximumPoolSize(7);
            assertThat(PoolInfo.direct(pool)).as("without a URL").isEmpty();
            pool.setJdbcUrl(" ");
            assertThat(PoolInfo.direct(pool)).isEmpty();
            pool.setJdbcUrl("jdbc:postgresql://db/app");
            assertThat(PoolInfo.direct(pool)).hasValue(new PoolInfo.Direct("jdbc:postgresql://db/app", new Properties()));
            pool.setUsername("me");
            pool.setPassword("secret");
            pool.addDataSourceProperty("sslmode", "require");
            Properties all = new Properties();
            all.setProperty("user", "me");
            all.setProperty("password", "secret");
            all.setProperty("sslmode", "require");
            for (DataSource either : List.of(pool, SchemaJdbc.wrap(pool, OTHER))) {
                assertThat(PoolInfo.maximumSize(either)).hasValue(7);
                assertThat(PoolInfo.direct(either)).hasValue(new PoolInfo.Direct("jdbc:postgresql://db/app", all));
                assertThat(PoolInfo.unpooled(either)).isFalse();
                assertThat(PoolInfo.hikariPool(either)).as("without the wrapper").containsSame(pool);
            }
        }
    }

    @Test
    void knowsAgroalToo() throws SQLException {
        try (AgroalDataSource pool = agroal(new SimplePassword("secret"), true); AgroalDataSource quiet = agroal(new Object(), false)) {
            Properties all = new Properties();
            all.setProperty("user", "me");
            all.setProperty("password", "secret");
            all.setProperty("sslmode", "require");
            for (DataSource either : List.of(pool, SchemaJdbc.wrap(pool, OTHER))) {
                assertThat(PoolInfo.maximumSize(either)).hasValue(7);
                assertThat(PoolInfo.direct(either)).hasValue(new PoolInfo.Direct("jdbc:postgresql://db/app", all));
                assertThat(PoolInfo.usage(either))
                    .hasValue("The pool has at most 7 connections, of which 0 are in use now while 0 callers wait");
            }
            assertThat(PoolInfo.usage(quiet)).as("without metrics").hasValue("The pool has at most 7 connections");
            assertThat(PoolInfo.direct(quiet)).as("with a password that only Agroal can make").isEmpty();
        }
    }

    /** Of its connections, one is in use and one is not. */
    @Test
    void countsAllConnectionsOfAnAgroalPool() throws Exception {
        try (HikariDataSource database = TestDb.createEmpty(1);
             AgroalDataSource pool = AgroalDataSource.from(new AgroalDataSourceConfigurationSupplier().metricsEnabled(true)
                 .connectionPoolConfiguration(config -> config.initialSize(2).maxSize(2).connectionFactoryConfiguration(factory -> factory
                     .jdbcUrl(database.getJdbcUrl()).principal(new NamePrincipal("postgres")).credential(new SimplePassword("")))));
             Connection _ = pool.getConnection()) {
            TestDb.await(() -> PoolInfo.use(pool).orElseThrow().open() == 2);
            assertThat(PoolInfo.use(pool)).hasValue(new PoolInfo.Use(2, 1, 0));
            assertThat(PoolInfo.hasRoom(pool)).isFalse();
        }
    }

    private static AgroalDataSource agroal(Object credential, boolean metrics) throws SQLException {
        return AgroalDataSource.from(new AgroalDataSourceConfigurationSupplier().metricsEnabled(metrics)
            .connectionPoolConfiguration(pool -> pool.maxSize(7).connectionFactoryConfiguration(factory -> factory
                .jdbcUrl("jdbc:postgresql://db/app").principal(new NamePrincipal("me")).credential(credential)
                .jdbcProperty("sslmode", "require"))));
    }

    @Test
    void knowsNothingOfOtherDataSources() {
        PGSimpleDataSource plain = new PGSimpleDataSource();
        assertThat(PoolInfo.unpooled(plain)).isTrue();
        assertThat(PoolInfo.maximumSize(plain)).isEmpty();
        assertThat(PoolInfo.direct(plain)).isEmpty();
        assertThat(PoolInfo.hikariPool(plain)).isEmpty();
        DataSource broken = (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {DataSource.class}, (_, _, _) -> {
            throw new SQLException("simulated");
        });
        assertThat(PoolInfo.maximumSize(broken)).isEmpty();
        DataSource worse = (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {DataSource.class}, (_, _, _) -> {
            throw new IllegalStateException("simulated");
        });
        assertThat(PoolInfo.snapshot(worse, new ConnectionWaits(worse))).isEmpty();
    }
}
