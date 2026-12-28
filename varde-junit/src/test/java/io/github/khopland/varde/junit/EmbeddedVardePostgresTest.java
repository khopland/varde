package io.github.khopland.varde.junit;

import java.io.File;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class EmbeddedVardePostgresTest {

    /** As in Quarkus, where each application that a test run starts has a class loader of its own. */
    @Test
    @SuppressWarnings("resource") // the server outlives the class loader, as the other tests use it
    void aCopyInAnotherClassLoaderUsesTheSameServer() throws Exception {
        URL[] classPath = Pattern.compile(File.pathSeparator, Pattern.LITERAL).splitAsStream(System.getProperty("java.class.path"))
            .map(EmbeddedVardePostgresTest::url).toArray(URL[]::new);
        URLClassLoader other = new URLClassLoader(classPath, ClassLoader.getPlatformClassLoader());
        Class<?> copy = other.loadClass(EmbeddedVardePostgres.class.getName());
        assertThat(copy).isNotSameAs(EmbeddedVardePostgres.class);

        try (EmbeddedVardePostgres.TestDatabase here = EmbeddedVardePostgres.createDatabase();
             AutoCloseable there = (AutoCloseable) copy.getMethod("createDatabase").invoke(null)) {
            DataSource theirs = (DataSource) there.getClass().getMethod("dataSource").invoke(there);
            assertThat(server(theirs)).isEqualTo(server(here.dataSource()));
            assertThat(query(theirs, "SELECT current_database()")).isNotEqualTo(query(here.dataSource(), "SELECT current_database()"));
            assertThat(query(theirs, "SELECT count(*) FROM varde.schema_version")).as("migrated").isNotEqualTo("0");
        }
    }

    /** Two test runs side by side may choose the same port. The one that comes second must not use the other's server. */
    @Test
    void aPortThatAnotherServerTookIsNotUsed() throws Exception {
        try (EmbeddedPostgres first = EmbeddedVardePostgres.start(0); EmbeddedPostgres second = EmbeddedVardePostgres.start(first.getPort())) {
            assertThat(second.getPort()).isNotEqualTo(first.getPort());
            assertThat(server(second.getPostgresDatabase())).isNotEqualTo(server(first.getPostgresDatabase()));
        }
    }

    private static String server(DataSource database) throws SQLException {
        return query(database, "SELECT inet_server_port() || ' ' || pg_postmaster_start_time()");
    }

    private static String query(DataSource database, String sql) throws SQLException {
        try (Connection conn = database.getConnection(); Statement statement = conn.createStatement(); ResultSet rs = statement.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }

    private static URL url(String path) {
        try {
            return Path.of(path).toUri().toURL();
        } catch (MalformedURLException e) {
            throw new IllegalArgumentException(e);
        }
    }
}
