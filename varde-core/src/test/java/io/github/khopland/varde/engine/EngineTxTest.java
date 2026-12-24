package io.github.khopland.varde.engine;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What the engine does to a connection, and when it tries again. */
class EngineTxTest {

    private final List<String> calls = new ArrayList<>();
    private boolean autoCommit;
    private boolean closed;
    private @Nullable String fails;

    private Connection connection() {
        return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {Connection.class}, (_, method, args) -> {
            String call = method.getName() + (args == null ? "" : " " + args[0]);
            switch (method.getName()) {
                case "getAutoCommit" -> {
                    if ("getAutoCommit".equals(fails)) {
                        throw new SQLException("closed");
                    }
                    return autoCommit;
                }
                case "isClosed" -> {
                    return closed;
                }
                case "setAutoCommit" -> autoCommit = (boolean) args[0];
                default -> { }
            }
            calls.add(call);
            if (call.equals(fails)) {
                throw new SQLException("no " + call);
            }
            return null;
        });
    }

    private String run(boolean mode, EngineTx.Work<String> work) {
        return EngineTx.run(this::connection, mode, new EngineTx.Attempt(), work);
    }

    /** So the push leaves how it commits to the caller. */
    @Test
    void aConnectionThatDoesNotSayMayBeInATransaction() {
        VardeEngine engine = (VardeEngine) Varde.builder(unreachable(new AtomicInteger())).nodeName("n").migrateSchema(false).build();
        assertThat(new CallerTx(engine, connection()).isOpen()).isTrue();
        autoCommit = true;
        assertThat(new CallerTx(engine, connection()).isOpen()).isFalse();
        fails = "getAutoCommit";
        assertThat(new CallerTx(engine, connection()).isOpen()).isTrue();
    }

    @Test
    void theModeOfAConnectionIsPutBack() {
        autoCommit = true;
        assertThat(run(false, _ -> "done")).isEqualTo("done");
        assertThat(calls).containsExactly("setAutoCommit false", "commit", "setAutoCommit true", "close");
        calls.clear();
        run(true, _ -> "");
        assertThat(calls).as("it has the right mode already").containsExactly("close");
        calls.clear();
        autoCommit = false;
        run(true, _ -> "");
        assertThat(calls).containsExactly("setAutoCommit true", "setAutoCommit false", "close");
    }

    @Test
    void aFailureRollsBackAndStaysTheOneThatIsThrown() {
        autoCommit = true;
        IllegalStateException failure = new IllegalStateException("work");
        assertThatThrownBy(() -> run(false, _ -> {
            throw failure;
        })).isSameAs(failure).hasNoSuppressedExceptions();
        assertThat(calls).containsExactly("setAutoCommit false", "rollback", "setAutoCommit true", "close");

        calls.clear();
        fails = "rollback";
        assertThatThrownBy(() -> run(false, _ -> {
            closed = true;
            throw failure;
        })).isSameAs(failure).satisfies(e -> assertThat(e.getSuppressed()).singleElement().isInstanceOf(SQLException.class));
        assertThat(calls).as("a broken connection is left as it is").containsExactly("setAutoCommit false", "rollback", "close");

        calls.clear();
        autoCommit = true;
        closed = false;
        fails = "setAutoCommit true";
        assertThat(run(false, _ -> "done")).as("the work is committed, whatever becomes of the connection").isEqualTo("done");
    }

    // ---- trying again ----

    private static EngineTx tx(DataSource ds) {
        return ((VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).maxDbInFlight(3).build()).tx;
    }

    private static DataSource unreachable(AtomicInteger connects) {
        return (DataSource) Proxy.newProxyInstance(EngineTxTest.class.getClassLoader(), new Class<?>[] {DataSource.class}, (_, method, _) -> {
            if (method.getName().equals("getConnection")) {
                connects.incrementAndGet();
                throw new SQLException("connection refused", "08001");
            }
            return method.getName().equals("isWrapperFor") ? false : null;
        });
    }

    /** The first tries fail after 25, 100, 400 and 1,000 ms. */
    @ParameterizedTest
    @CsvSource({ "2, 0, 25", "3, 0, 125", "4, 1, 525", "5, 1, 1525" })
    void anOutageIsLoggedOnceWhenItLasts(int failures, int logged, long waited) {
        AtomicInteger connects = new AtomicInteger();
        EngineTx tx = tx(unreachable(connects));
        long start = System.nanoTime();
        try (CapturedLog log = new CapturedLog()) {
            assertThatThrownBy(() -> tx.retrying(true, () -> connects.get() == failures, Duration.ofMinutes(1), _ -> ""))
                .hasMessage("Aborted database call because this node is fenced or closing");
            assertThat(log.lines("The database is out of reach; finished tasks wait to be committed")).hasSize(logged);
        }
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(Duration.ofMillis(waited));
        assertThat(tx.slots.availablePermits()).isEqualTo(3);
    }

    @Test
    void withoutAnOutageToWaitForItGivesUpAfterFourTries() {
        AtomicInteger connects = new AtomicInteger();
        EngineTx tx = tx(unreachable(connects));
        assertThatThrownBy(() -> tx.retrying(true, () -> false, _ -> "")).isInstanceOf(VardeException.class)
            .hasMessageContaining("connection refused");
        assertThat(connects).hasValue(4);
    }

    @Test
    void aThreadThatIsInterruptedGetsNoSlotAndStaysInterrupted() {
        AtomicInteger connects = new AtomicInteger();
        EngineTx tx = tx(unreachable(connects));
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> tx.auto(_ -> "")).hasMessage("Interrupted waiting for a database slot");
        } finally {
            assertThat(Thread.interrupted()).isTrue();
        }
        assertThat(connects).hasValue(0);
        assertThat(tx.slots.availablePermits()).isEqualTo(3);
    }
}
