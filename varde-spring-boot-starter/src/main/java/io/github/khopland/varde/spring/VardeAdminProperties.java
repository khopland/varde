package io.github.khopland.varde.spring;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Spring MVC admin endpoint configuration under {@code varde.admin.*}. */
@ConfigurationProperties(prefix = "varde.admin")
public class VardeAdminProperties {
    /** Opt-in: mount {@link VardeAdminController} on the app's own Spring MVC dispatcher. */
    private boolean enabled = false;
    /** Base path for the Spring MVC admin controller (default {@code /varde/admin}). */
    private String path = "/varde/admin";
    /** Timeout for each query the admin controllers run (default 10 s, as the dashboard's; {@code 0} disables it). */
    private Duration queryTimeout = DEFAULT_QUERY_TIMEOUT;

    /** The default {@code varde.admin.query-timeout}. */
    public static final Duration DEFAULT_QUERY_TIMEOUT = Duration.ofSeconds(10);

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getPath() {
        return path;
    }

    public void setPath(String path) {
        this.path = path;
    }

    public Duration getQueryTimeout() {
        return queryTimeout;
    }

    public void setQueryTimeout(Duration queryTimeout) {
        if (queryTimeout.isNegative()) {
            throw new IllegalArgumentException("varde.admin.query-timeout must be >= 0");
        }
        this.queryTimeout = queryTimeout;
    }
}
