package io.github.khopland.varde.engine;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;

/**
 * Applies Varde's versioned schema and repeatable SQL state machine functions idempotently.
 */
public final class SchemaMigrator {

    private static final String SCHEMA_RESOURCE = "/io/github/khopland/varde/db/V001__varde_schema.sql";
    private static final String FUNCTIONS_RESOURCE = "/io/github/khopland/varde/db/R__varde_functions.sql";

    private SchemaMigrator() {}

    public static void migrate(DataSource dataSource) {
        String schemaSql = loadResource(SCHEMA_RESOURCE);
        String functionsSql = loadResource(FUNCTIONS_RESOURCE);
        try (Connection conn = dataSource.getConnection()) {
            boolean previousAutoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            boolean completed = false;
            try (Statement stmt = conn.createStatement()) {
                // Serialize concurrent node startups migrating the same DB
                stmt.execute("SELECT pg_advisory_xact_lock(1003, 0)");
                stmt.execute(schemaSql);
                stmt.execute(functionsSql);
                conn.commit();
                completed = true;
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                throw t;
            } finally {
                if (completed || !conn.isClosed()) {
                    try {
                        conn.setAutoCommit(previousAutoCommit);
                    } catch (SQLException ignored) {
                        // Connection may already be broken
                    }
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to migrate Varde schema", e);
        }
    }

    private static String loadResource(String path) {
        try (InputStream in = SchemaMigrator.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new VardeException("Missing SQL resource: " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new VardeException("Failed to read SQL resource: " + path, e);
        }
    }
}
