package io.github.khopland.varde.engine;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;

/**
 * Applies Varde's versioned DDL schema scripts (each at most once, tracked in {@code varde.schema_version}).
 *
 * <p>The scripts are the same files Flyway or Liquibase would apply, so both paths produce the same schema.
 */
public final class SchemaMigrator {

    /** Classpath location to pass to Flyway's {@code locations(...)} when managing Varde's schema externally. */
    public static final String FLYWAY_LOCATION = "classpath:io/github/khopland/varde/db";

    /** Classpath master changelog to include from Liquibase when managing Varde's schema externally. */
    public static final String LIQUIBASE_CHANGELOG = "classpath:io/github/khopland/varde/db/liquibase/varde-changelog.xml";

    private static final String DB_DIR = "/io/github/khopland/varde/db/";

    /** Versioned scripts in order; each records its own row in {@code varde.schema_version}. */
    private static final List<Versioned> VERSIONED = List.of(
        new Versioned(1, "V001__varde_schema.sql"),
        new Versioned(2, "V002__varde_rate_limit.sql"),
        new Versioned(3, "V003__varde_lifo_ordering.sql"),
        new Versioned(4, "V004__varde_topic_family_key.sql")
    );

    private SchemaMigrator() {}

    /** Ordered list of versioned SQL script filenames under {@code /io/github/khopland/varde/db/}. */
    public static List<String> scriptNames() {
        return VERSIONED.stream().map(Versioned::resource).toList();
    }

    public static void migrate(DataSource dataSource) {
        migrate(dataSource, SqlSchema.DEFAULT);
    }

    /** Applies the scripts to {@code schema} (created if missing). */
    public static void migrate(DataSource dataSource, SqlSchema schema) {
        try (Connection conn = SchemaJdbc.wrap(dataSource, schema).getConnection()) {
            boolean previousAutoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            boolean completed = false;
            try (Statement stmt = conn.createStatement()) {
                // Serialize concurrent node startups migrating the same DB
                stmt.execute("SELECT pg_advisory_xact_lock(1003, 0)");
                Set<Integer> applied = appliedVersions(stmt);
                for (Versioned v : VERSIONED) {
                    if (!applied.contains(v.version())) {
                        stmt.execute(loadResource(DB_DIR + v.resource()));
                    }
                }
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

    /**
     * Every versioned script rendered for {@code schema}, in order, for applying the DDL with your own
     * tooling. Flyway can also apply the bundled scripts as they are, for the default schema only.
     */
    public static List<String> script(SqlSchema schema) {
        List<String> out = new java.util.ArrayList<>(VERSIONED.size());
        for (Versioned v : VERSIONED) {
            out.add(schema.render(loadResource(DB_DIR + v.resource())));
        }
        return List.copyOf(out);
    }

    private static Set<Integer> appliedVersions(Statement stmt) throws SQLException {
        Set<Integer> applied = new HashSet<>();
        try (ResultSet rs = stmt.executeQuery("SELECT to_regclass('varde.schema_version') IS NOT NULL")) {
            rs.next();
            if (!rs.getBoolean(1)) {
                return applied;
            }
        }
        try (ResultSet rs = stmt.executeQuery("SELECT version FROM varde.schema_version")) {
            while (rs.next()) {
                applied.add(rs.getInt(1));
            }
        }
        return applied;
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

    private record Versioned(int version, String resource) {}
}
