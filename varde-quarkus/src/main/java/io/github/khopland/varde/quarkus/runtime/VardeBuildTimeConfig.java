package io.github.khopland.varde.quarkus.runtime;

import java.util.Optional;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

/** What is decided when the application is built. */
@ConfigMapping(prefix = "quarkus.varde")
@ConfigRoot(phase = ConfigPhase.BUILD_AND_RUN_TIME_FIXED)
public interface VardeBuildTimeConfig {
    /** Whether the application has Varde. */
    @WithDefault("true")
    boolean enabled();

    /** The name of the Quarkus data source with Varde's tables, if it isn't the default one. */
    Optional<String> dataSource();

    /** Workflows, with {@code varde-workflow}. */
    Module workflow();

    /** Feeds, with {@code varde-feed}. */
    Module feed();

    /** Schedules, with {@code varde-recurring}. */
    Module recurring();

    /** Metrics, with {@code varde-micrometer} and a Quarkus registry extension. */
    Module metrics();

    /** Traces, with {@code varde-opentelemetry} and {@code quarkus-opentelemetry}. */
    Module opentelemetry();

    /** Health checks, with {@code quarkus-smallrye-health}. */
    Module health();

    /** The dashboard, with {@code varde-ui}. */
    Ui ui();

    /** The admin REST API, with {@code quarkus-rest-jackson}. */
    Admin admin();

    /** A part that can be turned off. */
    interface Module {
        /** Whether to use it if what it needs is there. */
        @WithDefault("true")
        boolean enabled();
    }

    /** The dashboard. */
    interface Ui {
        /** Whether to serve the dashboard. By default only in dev mode. */
        Optional<Boolean> enabled();

        /** Where it is, below {@code quarkus.http.root-path}. */
        @WithDefault("/varde")
        String path();
    }

    /** The admin REST API. */
    interface Admin {
        /** Whether to serve the admin REST API. Protect its path before you do. */
        @WithDefault("false")
        boolean enabled();

        /** Where it is, below {@code quarkus.http.root-path} and {@code quarkus.rest.path}. */
        @WithDefault("/varde/admin")
        String path();
    }
}
