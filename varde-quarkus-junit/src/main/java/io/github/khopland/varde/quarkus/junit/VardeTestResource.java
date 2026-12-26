package io.github.khopland.varde.quarkus.junit;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.engine.Debugger;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import com.zaxxer.hikari.HikariDataSource;
import io.quarkus.test.common.QuarkusTestResourceConfigurableLifecycleManager;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jetbrains.annotations.ApiStatus.Internal;
import org.jspecify.annotations.Nullable;

/** Configures the application for a {@link VardeTest}. */
@Internal
public final class VardeTestResource implements QuarkusTestResourceConfigurableLifecycleManager<VardeTest> {
    static final String PROCESSING = "varde.test.processing";
    /** The names of the properties that are set here. */
    private static final String DEFAULTS = "varde.test.defaults";
    private static final String URL = "quarkus.datasource.jdbc.url";

    private @Nullable VardeTest test;
    private EmbeddedVardePostgres.@Nullable TestDatabase database;

    @Override
    public void init(VardeTest annotation) {
        test = annotation;
    }

    @Override
    public Map<String, String> start() {
        VardeTest given = Objects.requireNonNull(test, "test");
        Map<String, String> properties = new HashMap<>();
        if (!isConfigured("quarkus.varde.heartbeat-interval")) {
            properties.put("quarkus.varde.heartbeat-interval", "200ms");
        }
        // Or else a test that stops at a breakpoint would lose its task
        if (!Debugger.startedThisJvm() && !isConfigured("quarkus.varde.node-lease")) {
            properties.put("quarkus.varde.node-lease", "2s");
        }
        if (given.embeddedPostgres() && !isConfigured(URL)) {
            EmbeddedVardePostgres.TestDatabase made = EmbeddedVardePostgres.createDatabase();
            database = made;
            HikariDataSource pool = made.dataSource();
            properties.put(URL, pool.getJdbcUrl());
            properties.put("quarkus.datasource.username", pool.getUsername());
            properties.put("quarkus.datasource.password", "embedded"); // it takes any, but Quarkus wants one
        }
        properties.put(DEFAULTS, String.join(",", properties.keySet()));
        properties.put(PROCESSING, given.processing().name());
        return properties;
    }

    /** Whether the application says what this is. What the test class before this one was given can still be seen here. */
    private static boolean isConfigured(String property) {
        Config config = ConfigProvider.getConfig();
        return config.getOptionalValue(property, String.class).isPresent()
            && !config.getOptionalValue(DEFAULTS, String.class).map(given -> List.of(given.split(","))).orElse(List.of()).contains(property);
    }

    @Override
    public void stop() {
        if (database != null) {
            database.close();
            database = null;
        }
    }
}
