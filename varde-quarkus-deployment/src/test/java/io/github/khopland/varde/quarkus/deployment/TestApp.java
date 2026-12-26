package io.github.khopland.varde.quarkus.deployment;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import com.zaxxer.hikari.HikariDataSource;
import io.quarkus.bootstrap.classloading.QuarkusClassLoader;
import io.quarkus.test.QuarkusExtensionTest;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jspecify.annotations.Nullable;

/** Applications to test with, each with a fresh database. */
final class TestApp {

    private TestApp() {}

    static QuarkusExtensionTest with(Class<?>... classes) {
        QuarkusExtensionTest test = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(classes).addClass(TestApp.class));
        if (TestApp.class.getClassLoader() instanceof QuarkusClassLoader) {
            return test; // the test class is loaded again by the application, where this value is not used
        }
        return test
            .overrideConfigKey("quarkus.datasource.jdbc.url", database())
            .overrideConfigKey("quarkus.datasource.username", "postgres")
            .overrideConfigKey("quarkus.datasource.password", "postgres")
            .overrideConfigKey("quarkus.http.test-port", "0")
            .overrideRuntimeConfigKey("quarkus.otel.sdk.disabled", "true")
            .overrideConfigKey("quarkus.varde.heartbeat-interval", "200ms");
    }

    static String database() {
        try (HikariDataSource pool = EmbeddedVardePostgres.createDatabase().dataSource()) {
            return pool.getJdbcUrl();
        }
    }

    /** A database without Varde's tables. */
    static String emptyDatabase() {
        if (TestApp.class.getClassLoader() instanceof QuarkusClassLoader) {
            return ""; // as above
        }
        try (HikariDataSource pool = EmbeddedVardePostgres.createDatabase().dataSource();
             Connection connection = pool.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("DROP SCHEMA varde CASCADE");
            return pool.getJdbcUrl();
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Waits for what a worker does on a thread of its own. */
    static void await(Object what, Supplier<Boolean> done) {
        long end = System.nanoTime() + 10_000_000_000L;
        while (!done.get()) {
            if (System.nanoTime() > end) {
                throw new AssertionError("This didn't happen within 10 s: " + what);
            }
            LockSupport.parkNanos(5_000_000);
        }
    }

    /** Sends a request below the root path of the application under test, with headers as names and values in turn. */
    static HttpResponse<String> send(String method, String path, @Nullable String body, String... headers) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(
            URI.create(ConfigProvider.getConfig().getValue("test.url", String.class) + path))
            .method(method, body == null ? BodyPublishers.noBody() : BodyPublishers.ofString(body));
        if (body != null) {
            request.header("Content-Type", "application/json");
        }
        if (headers.length > 0) {
            request.headers(headers);
        }
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(request.build(), BodyHandlers.ofString());
        }
    }

    static HttpResponse<String> get(String path, String... headers) throws Exception {
        return send("GET", path, null, headers);
    }
}
