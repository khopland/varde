package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatObject;

import java.sql.SQLException;
import java.sql.SQLTransactionRollbackException;
import java.sql.SQLTransientConnectionException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class TransientSqlTest {

    /** What may be tried again, and whether Postgres is sure to have rolled back, so that a commit may be, too. */
    @ParameterizedTest
    @CsvSource({
        "08006, true, false", "08P01, true, false", "57P01, true, false", "57P02, true, false",
        "57P03, true, true", "40001, true, true", "40P01, true, true", "53300, true, true", "55P03, true, true",
        "23505, false, false", "42601, false, false", "0, false, false", "'', false, false", ", false, false"
    })
    void tellsWhatMayBeTriedAgain(@Nullable String state, boolean again, boolean rolledBack) {
        SQLException e = new SQLException("simulated", state);
        assertThat(TransientSql.isTransient(e)).isEqualTo(again);
        assertThat(TransientSql.isGuaranteedRolledBack(e)).isEqualTo(rolledBack);
        assertThat(TransientSql.isTransientState(state)).isEqualTo(again);
        assertThat(TransientSql.isGuaranteedRolledBackState(state)).isEqualTo(rolledBack);
        // An answer that says no, rather than none at all
        assertThat(TransientSql.isRefused(e)).isEqualTo(state != null && (rolledBack || !again));
        assertThat(TransientSql.isTransient(new IllegalStateException("wrapped", new IllegalStateException(e)))).isEqualTo(again);
    }

    @Test
    void onlyAnAnswerFromPostgresIsARefusal() {
        assertThat(TransientSql.isRefused(null)).isFalse();
        assertThat(TransientSql.isRefused(new IllegalStateException())).isFalse();
        assertThat(TransientSql.isTransient(null)).isFalse();
    }

    @Test
    void looksAtEachFailureOfABatch() {
        SQLException batch = new SQLException("batch", "22000");
        batch.setNextException(new SQLException("first", "22000"));
        batch.setNextException(new SQLException("second", "40P01"));
        assertThat(TransientSql.isTransient(batch)).isTrue();
        assertThat(TransientSql.isGuaranteedRolledBack(batch)).isTrue();
    }

    @Test
    @Timeout(1)
    void survivesCausesThatGoInCircles() {
        IllegalStateException one = new IllegalStateException();
        IllegalStateException two = new IllegalStateException(one);
        one.initCause(two);
        assertThat(TransientSql.isTransient(one)).isFalse();
        assertThatObject(TransientSql.unreachable(one)).isNull();

        SQLException first = new SQLException("first", "22000");
        SQLException second = new SQLException("second", "22000");
        first.setNextException(second);
        second.setNextException(first);
        assertThat(TransientSql.isTransient(first)).isFalse();
    }

    @ParameterizedTest
    @CsvSource({ "08001, true", "28P01, true", "3D000, true", "53300, true", "57P03, true", "57P01, false", "42P01, false", ", false" })
    void tellsWhyThereIsNoConnection(@Nullable String state, boolean unreachable) {
        SQLException driver = new SQLException("simulated", state);
        assertThatObject(TransientSql.unreachable(new IllegalStateException(driver))).isSameAs(unreachable ? driver : null);
    }

    /** The pool says only that it waited. */
    @Test
    void theDriversReasonGoesBeforeThatOfThePool() {
        SQLException driver = new SQLException("password authentication failed", "28P01");
        assertThatObject(TransientSql.unreachable(new SQLTransientConnectionException("timed out", driver))).isSameAs(driver);
        SQLException pool = new SQLTransientConnectionException("timed out", new SQLException("syntax", "42601"));
        assertThatObject(TransientSql.unreachable(pool)).isSameAs(pool);
    }

    @Test
    void someExceptionsNeedNoState() {
        assertThat(TransientSql.isTransient(new SQLTransientConnectionException("timed out"))).isTrue();
        assertThat(TransientSql.isGuaranteedRolledBack(new SQLTransientConnectionException("timed out"))).isFalse();
        assertThat(TransientSql.isTransient(new SQLTransactionRollbackException("deadlock"))).isTrue();
        assertThat(TransientSql.isGuaranteedRolledBack(new SQLTransactionRollbackException("deadlock"))).isTrue();
    }
}
