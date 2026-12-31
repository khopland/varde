package io.github.khopland.varde.spring;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.util.Credentials;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.assertj.core.api.Assertions.assertThat;

/** The pool of its own that heartbeats get connects like the application's pool does, or isn't there. */
class VardeHeartbeatPoolTest {

    interface Check {
        void on(@Nullable HikariDataSource pool) throws Exception;
    }

    private static void poolFor(Supplier<DataSource> dataSource, Check check) {
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeHeartbeatPoolAutoConfiguration.class))
            .withBean(DataSource.class, dataSource)
            .run(ctx -> check.on((HikariDataSource) ctx.getBean(VardeHeartbeatPool.class).dataSource()));
    }

    @Test
    void connectsLikeTheApplicationsPool() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            HikariConfig config = new HikariConfig();
            config.setJdbcUrl(db.dataSource().getJdbcUrl());
            config.setCredentialsProvider(() -> Credentials.of(db.dataSource().getUsername(), db.dataSource().getPassword()));
            config.setSchema("varde");
            config.setCatalog(db.name());
            config.setConnectionInitSql("SET application_name = 'orders'");
            config.setConnectionTestQuery("SELECT 1");
            config.setMaxLifetime(600_000L);
            config.setKeepaliveTime(60_000L);
            config.setIdleTimeout(120_000L);
            config.setInitializationFailTimeout(5_000L);
            config.setTransactionIsolation("TRANSACTION_READ_COMMITTED");
            config.addDataSourceProperty("options", "-c work_mem=5MB");
            config.setMaximumPoolSize(1);
            poolFor(() -> new HikariDataSource(config), pool -> {
                assertThat(pool).isNotNull();
                assertThat(pool.getMaximumPoolSize()).isEqualTo(2);
                assertThat(pool.getConnectionTestQuery()).isEqualTo("SELECT 1");
                assertThat(pool.getMaxLifetime()).isEqualTo(600_000L);
                assertThat(pool.getKeepaliveTime()).isEqualTo(60_000L);
                assertThat(pool.getIdleTimeout()).isEqualTo(120_000L);
                assertThat(pool.getInitializationFailTimeout()).isEqualTo(5_000L);
                assertThat(pool.getTransactionIsolation()).isEqualTo("TRANSACTION_READ_COMMITTED");
                try (Connection connection = pool.getConnection(); var statement = connection.createStatement();
                     var row = statement.executeQuery("SELECT current_schema, current_setting('application_name'), "
                         + "current_setting('work_mem'), current_database()")) {
                    row.next();
                    assertThat(row.getString(1)).isEqualTo("varde");
                    assertThat(row.getString(2)).isEqualTo("orders");
                    assertThat(row.getString(3)).isEqualTo("5MB");
                    assertThat(row.getString(4)).isEqualTo(db.name());
                }
            });
        }
    }

    @Test
    void findsThePoolInsideAWrapper() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            poolFor(() -> new DelegatingDataSource(db.dataSource()),
                pool -> {
                    assertThat(pool).isNotNull().isNotSameAs(db.dataSource());
                    assertThat(db.dataSource().getTransactionIsolation()).isNull();
                    assertThat(pool.getTransactionIsolation()).as("One that was not set").isEqualTo("TRANSACTION_READ_COMMITTED");
                });
        }
    }

    @Test
    void waitsAThirdOfTheLeaseForAConnection() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            Map.of("1s", 1_000L, "4500ms", 1_500L, "29s", 9_666L, "60s", 10_000L, Long.MAX_VALUE + "s", 10_000L).forEach((lease, timeout) ->
                new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(VardeHeartbeatPoolAutoConfiguration.class))
                    .withBean(DataSource.class, db::dataSource)
                    .withPropertyValues("varde.node-lease=" + lease)
                    .run(ctx -> assertThat(ctx.getBean(VardeHeartbeatPool.class).dataSource())
                        .isInstanceOfSatisfying(HikariDataSource.class, pool ->
                            assertThat(pool.getConnectionTimeout()).as(lease).isEqualTo(timeout))));
        }
    }

    @Test
    void thereIsNoneWithoutAPoolToCopyOrADatabaseToReach() {
        poolFor(() -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/none"), pool -> assertThat(pool).isNull());
        poolFor(Unhelpful::new, pool -> assertThat(pool).isNull());
        poolFor(() -> {
            HikariDataSource unreachable = new HikariDataSource();
            unreachable.setJdbcUrl("jdbc:postgresql://127.0.0.1:1/none");
            return unreachable;
        }, pool -> assertThat(pool).as("Heartbeats use the application's pool then").isNull());
    }

    /** Can't even say what it wraps. */
    private static final class Unhelpful extends AbstractDataSource {
        @Override
        public Connection getConnection() throws SQLException {
            throw new SQLException("no");
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            throw new SQLException("no");
        }

        @Override
        public boolean isWrapperFor(Class<?> type) throws SQLException {
            throw new SQLException("can't tell");
        }
    }
}
