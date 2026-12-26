package io.github.khopland.varde.engine;

import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.VardeException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/**
 * Where a call from the application writes: on the connection it passed to {@code varde.on}, in the transaction it has
 * open, or in one of our own.
 */
final class CallerTx {

    @FunctionalInterface
    interface Work<R extends @Nullable Object> {
        /** Gives {@code afterCommit} what to do once the write is visible. */
        R run(Connection conn, Consumer<Runnable> afterCommit) throws SQLException;
    }

    private final VardeEngine engine;
    private final @Nullable Connection connection;
    /** For the caller's connection: runs when they say that they committed. */
    private final Queue<Runnable> pending = new ConcurrentLinkedQueue<>();

    CallerTx(VardeEngine engine, @Nullable Connection connection) {
        this.engine = engine;
        this.connection = connection;
    }

    /** The caller's open transaction, if the call joins one that ends after it. */
    Optional<TransactionBinding.ActiveTransaction> bound() {
        return connection != null ? Optional.empty() : engine.config.transactionBinding().current();
    }

    /** Whether the caller commits what the call writes, and so decides how. */
    boolean isOpen() {
        return connection != null ? !isAutoCommit(connection) : bound().isPresent();
    }

    /** {@code pipelined} work needs no transaction of its own: it writes in one round trip. */
    <R extends @Nullable Object> R run(boolean pipelined, Work<R> work) {
        List<Runnable> actions = new ArrayList<>();
        Optional<TransactionBinding.ActiveTransaction> bound = bound();
        R result;
        Consumer<Runnable> after = Runnable::run;
        if (connection != null) {
            result = on(connection, work, actions);
            if (!isAutoCommit(connection)) {
                after = pending::add;
            }
        } else if (bound.isPresent()) {
            Connection conn = bound.get().connection()
                .orElseThrow(() -> new VardeException(EngineDiagnostics.wrongTransactionDataSource(
                    bound.get().boundDataSourceDescription(), engine.dataSource).renderPlain()));
            try {
                result = on(conn, work, actions);
            } finally {
                bound.get().release(conn);
            }
            after = bound.get()::afterCommit;
        } else {
            EngineTx.Work<R> own = conn -> work.run(conn, actions::add);
            result = pipelined ? engine.tx.auto(own) : engine.tx.tx(own);
        }
        actions.forEach(after);
        return result;
    }

    private <R extends @Nullable Object> R on(Connection conn, Work<R> work, List<Runnable> actions) {
        try {
            return work.run(SchemaJdbc.wrap(conn, engine.config.schema()), actions::add);
        } catch (SQLException e) {
            throw new VardeException("Database call failed: " + e.getMessage(), e);
        }
    }

    private static boolean isAutoCommit(Connection connection) {
        try {
            return connection.getAutoCommit();
        } catch (SQLException e) {
            return false;
        }
    }

    void committed() {
        for (Runnable action = pending.poll(); action != null; action = pending.poll()) {
            action.run();
        }
    }
}
