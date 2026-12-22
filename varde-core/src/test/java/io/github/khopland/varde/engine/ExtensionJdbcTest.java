package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

class ExtensionJdbcTest {

    /** A connection that records its calls and fails the ones it is told to. */
    private static final class FakeConnection {
        final List<String> calls = new ArrayList<>();
        boolean autoCommit = true;
        boolean failRollback;
        boolean failSetAutoCommitBack;
        boolean failCommit;

        Connection proxy() {
            return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (p, method, args) -> invoke(method.getName(), args));
        }

        private @Nullable Object invoke(String name, Object @Nullable [] args) throws SQLException {
            calls.add(name);
            switch (name) {
                case "getAutoCommit" -> {
                    return autoCommit;
                }
                case "setAutoCommit" -> {
                    boolean value = (Boolean) args[0];
                    if (value && failSetAutoCommitBack) {
                        throw new SQLException("set auto-commit failed");
                    }
                    autoCommit = value;
                    return null;
                }
                case "commit" -> {
                    if (failCommit) {
                        throw new SQLException("commit failed");
                    }
                    return null;
                }
                case "rollback" -> {
                    if (failRollback) {
                        throw new SQLException("rollback failed");
                    }
                    return null;
                }
                case "close" -> {
                    return null;
                }
                default -> throw new UnsupportedOperationException(name);
            }
        }
    }

    @Test
    void commitsAndRestoresAutoCommitWhenTheWorkReturns() throws SQLException {
        FakeConnection fake = new FakeConnection();

        String result = ExtensionJdbc.inTransaction(fake.proxy(), conn -> "done");

        assertThat(result).isEqualTo("done");
        assertThat(fake.calls).containsSubsequence("setAutoCommit", "commit", "setAutoCommit");
        assertThat(fake.calls).doesNotContain("rollback");
        assertThat(fake.autoCommit).isTrue();
    }

    @Test
    void keepsTheWorksFailureWhenRollbackAndRestoreFailToo() {
        FakeConnection fake = new FakeConnection();
        fake.failRollback = true;
        fake.failSetAutoCommitBack = true;
        IllegalStateException primary = new IllegalStateException("handler failed");

        assertThatThrownBy(() -> ExtensionJdbc.inTransaction(fake.proxy(), conn -> {
            throw primary;
        }))
            .isSameAs(primary)
            .satisfies(t -> assertThat(t.getSuppressed())
                .singleElement()
                .extracting(Throwable::getMessage)
                .isEqualTo("rollback failed"));
        assertThat(fake.calls).contains("rollback").doesNotContain("commit");
    }

    @Test
    void rollsBackWhenTheCommitFails() {
        FakeConnection fake = new FakeConnection();
        fake.failCommit = true;

        assertThatThrownBy(() -> ExtensionJdbc.inTransaction(fake.proxy(), conn -> 1))
            .isInstanceOf(SQLException.class)
            .hasMessage("commit failed");
        assertThat(fake.calls).containsSubsequence("commit", "rollback", "setAutoCommit");
    }

    @Test
    void wrapsSqlFailuresFromADataSourceWithTheGivenMessage() {
        FakeConnection fake = new FakeConnection();
        SQLException cause = new SQLException("boom");

        assertThatThrownBy(() -> ExtensionJdbc.inTransactionVoid(
            SimpleDataSource.of(fake.proxy()), "Failed to do it", conn -> {
                throw cause;
            }))
            .isInstanceOf(VardeException.class)
            .hasMessage("Failed to do it")
            .hasCause(cause);
        assertThat(fake.calls).contains("rollback", "close");
    }

    @Test
    void autoCommitWorkRunsWithAutoCommitOnAndPutsTheModeBack() throws SQLException {
        FakeConnection fake = new FakeConnection();
        fake.autoCommit = false;
        List<Boolean> seen = new ArrayList<>();

        ExtensionJdbc.inAutoCommit(SimpleDataSource.of(fake.proxy()), conn -> seen.add(conn.getAutoCommit()));

        assertThat(seen).containsExactly(true);
        assertThat(fake.autoCommit).isFalse();
        assertThat(fake.calls).doesNotContain("commit", "rollback");
    }

    @Test
    void encodesHeadersLikeTheEngine() {
        assertThat(ExtensionJdbc.headersJson(Map.of())).isEqualTo("{}");
        assertThat(ExtensionJdbc.headersJson(Map.of("k", "a\"b\n"))).isEqualTo("{\"k\":\"a\\\"b\\u000a\"}");
        assertThat(ExtensionJdbc.headers("{\"k\": \"a\\\"b\\u000a\"}")).isEqualTo(Map.of("k", "a\"b\n"));
        assertThat(ExtensionJdbc.headers(null)).isEmpty();
    }

    @Test
    void reportsAMissingSqlResource() {
        assertThatThrownBy(() -> ExtensionJdbc.loadSqlResource(ExtensionJdbcTest.class, "no-such.sql"))
            .isInstanceOf(VardeException.class)
            .hasMessageContaining("no-such.sql");
    }

    /** A data source that hands out one connection. */
    private static final class SimpleDataSource {
        static javax.sql.DataSource of(Connection conn) {
            return (javax.sql.DataSource) Proxy.newProxyInstance(
                javax.sql.DataSource.class.getClassLoader(),
                new Class<?>[] {javax.sql.DataSource.class},
                (p, method, args) -> {
                    if (method.getName().equals("getConnection")) {
                        return conn;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        }
    }
}
