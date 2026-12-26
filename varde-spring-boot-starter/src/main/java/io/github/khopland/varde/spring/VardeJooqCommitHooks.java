package io.github.khopland.varde.spring;

import java.sql.Connection;
import java.util.Objects;
import java.util.function.Consumer;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Task;

import org.jooq.ConnectionProvider;
import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.jooq.impl.DefaultConfiguration;

/**
 * jOOQ adapters for {@link Task#onCommit(CommitHook)} (optional: requires {@code org.jooq:jooq} on
 * the classpath).
 *
 * <p>All SQL executes strictly inside Varde's completion transaction on Varde's already-open
 * connection; no connection is held while the handler runs.
 */
public final class VardeJooqCommitHooks {

    private VardeJooqCommitHooks() {}

    /**
     * Returns a {@link CommitHook} that derives a {@link DSLContext} from an existing
     * Spring-configured {@code dsl} (preserving its dialect, {@code Settings}, listeners, and
     * converters) bound to Varde's completion connection.
     */
    public static CommitHook using(DSLContext dsl, Consumer<DSLContext> action) {
        Objects.requireNonNull(dsl, "dsl");
        Objects.requireNonNull(action, "action");
        return conn -> {
            ConnectionProvider provider = new NoCloseConnectionProvider(conn);
            action.accept(dsl.configuration().derive(provider).dsl());
        };
    }

    /**
     * Returns a {@link CommitHook} that creates a Postgres {@link DSLContext} directly on Varde's
     * completion connection.
     */
    public static CommitHook dsl(Consumer<DSLContext> action) {
        Objects.requireNonNull(action, "action");
        return conn -> {
            ConnectionProvider provider = new NoCloseConnectionProvider(conn);
            action.accept(DSL.using(new DefaultConfiguration().set(SQLDialect.POSTGRES).set(provider)));
        };
    }

    private static final class NoCloseConnectionProvider implements ConnectionProvider {
        private final Connection connection;

        NoCloseConnectionProvider(Connection connection) {
            this.connection = CommitConnectionDataSource.nonClosing(connection);
        }

        @Override
        public Connection acquire() {
            return connection;
        }

        @Override
        public void release(Connection connection) {
            // Varde owns and closes this connection after the completion transaction finishes.
        }
    }
}
