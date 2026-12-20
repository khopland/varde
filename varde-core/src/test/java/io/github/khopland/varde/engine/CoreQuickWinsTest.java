package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.sql.SQLTransactionRollbackException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledThreadPoolExecutor;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.VardeObserver;
import org.junit.jupiter.api.Test;

class CoreQuickWinsTest {

    @Test
    void deadlineGuardRemovesCancelledFutureFromSchedulerQueueImmediately() {
        ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(1, r ->
            Thread.ofPlatform().daemon(true).name("test-deadline").unstarted(r));
        scheduler.setRemoveOnCancelPolicy(true);
        try {
            BatchDeadline deadline = new BatchDeadline(Duration.ofHours(1), InstantSource.system());
            ActiveTaskHandle<?>[] empty = new ActiveTaskHandle<?>[0];
            for (int i = 0; i < 100; i++) {
                try (DeadlineGuard _ = new DeadlineGuard(scheduler, deadline, empty)) {
                    // complete immediately
                }
            }
            assertThat(scheduler.getQueue()).isEmpty();
        } finally {
            scheduler.shutdownNow();
        }
    }

    @Test
    void transientSqlInspectsNextExceptionAndJdbcTransientSubclasses() {
        SQLException outer = new SQLException("batch error", "22000");
        outer.setNextException(new SQLException("deadlock", "40P01"));
        assertThat(TransientSql.isTransient(outer)).isTrue();

        assertThat(TransientSql.isTransient(new SQLTransientConnectionException("pool timeout"))).isTrue();
        assertThat(TransientSql.isTransient(new SQLTransactionRollbackException("tx rollback"))).isTrue();
        assertThat(TransientSql.isTransient(new SQLException("syntax error", "42601"))).isFalse();

        // Ambiguous-commit connection/shutdown errors must not be retried once a write/COMMIT is sent
        assertThat(TransientSql.isTransient(new SQLException("connection failure", "08006"))).isTrue();
        assertThat(TransientSql.isGuaranteedRolledBack(new SQLException("connection failure", "08006"))).isFalse();
        assertThat(TransientSql.isGuaranteedRolledBack(new SQLException("admin shutdown", "57P01"))).isFalse();
        assertThat(TransientSql.isGuaranteedRolledBack(new SQLTransientConnectionException("pool timeout"))).isFalse();
        assertThat(TransientSql.isGuaranteedRolledBack(new SQLException("serialization", "40001"))).isTrue();
        assertThat(TransientSql.isGuaranteedRolledBack(new SQLException("deadlock", "40P01"))).isTrue();
        assertThat(TransientSql.isGuaranteedRolledBack(new SQLTransactionRollbackException("tx rollback"))).isTrue();
    }

    @Test
    void compositeObserverClosesAllScopesAndDeliversEventsWhenOneThrows() {
        List<String> closed = new ArrayList<>();
        List<String> events = new ArrayList<>();

        VardeObserver first = new VardeObserver() {
            @Override
            public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
                return () -> closed.add("first");
            }

            @Override
            public void onPush(String topic, PushResult.Status status) {
                events.add("first");
                throw new IllegalStateException("first-boom");
            }
        };
        VardeObserver second = new VardeObserver() {
            @Override
            public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
                return () -> {
                    closed.add("second");
                    throw new IllegalStateException("second-close-boom");
                };
            }

            @Override
            public void onPush(String topic, PushResult.Status status) {
                events.add("second");
            }
        };

        VardeObserver composite = VardeObserver.composite(List.of(first, second));
        VardeObserver.Scope scope = composite.openExecutionScope(null, Map.of());
        assertThatThrownBy(scope::close)
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("second-close-boom");
        // First scope must still be closed even though second threw on close
        assertThat(closed).containsExactly("second", "first");

        assertThatThrownBy(() -> composite.onPush("t", PushResult.Status.ENQUEUED))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("first-boom");
        // Second observer must still receive the event even though first threw
        assertThat(events).containsExactly("first", "second");
    }
}
