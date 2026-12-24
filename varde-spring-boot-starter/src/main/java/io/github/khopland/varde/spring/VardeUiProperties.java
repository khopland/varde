package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Dashboard configuration under {@code varde.ui.*}. */
@ConfigurationProperties(prefix = "varde.ui")
public class VardeUiProperties {
    private boolean enabled = false;
    private String host = "127.0.0.1";
    private int port = 8085;
    /** Token of those who may do everything. */
    private @Nullable String bearerToken;
    /** Token of those who may only look, and not at payloads. */
    private @Nullable String viewerToken;
    /**
     * Further hosts the dashboard is opened at, such as varde.example.com or 10.0.0.5:8085. Needed
     * behind a proxy, and to listen on every interface (0.0.0.0 or ::).
     */
    private List<String> allowedHosts = new ArrayList<>();
    /** How long one API request may run before it is cut off with {@code 503} (default 30 s). */
    private Duration requestTimeout = Duration.ofSeconds(30);
    /** API requests served at once; another waits up to 2 s for a slot, then gets {@code 503} (default 8). */
    private int maxConcurrentRequests = 8;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("varde.ui.port must be in [0, 65535]");
        }
        this.port = port;
    }

    public @Nullable String getBearerToken() {
        return bearerToken;
    }

    public void setBearerToken(@Nullable String bearerToken) {
        this.bearerToken = bearerToken;
    }

    public @Nullable String getViewerToken() {
        return viewerToken;
    }

    public void setViewerToken(@Nullable String viewerToken) {
        this.viewerToken = viewerToken;
    }

    public List<String> getAllowedHosts() {
        return allowedHosts;
    }

    public void setAllowedHosts(List<String> allowedHosts) {
        this.allowedHosts = allowedHosts != null ? new ArrayList<>(allowedHosts) : new ArrayList<>();
    }

    public Duration getRequestTimeout() {
        return requestTimeout;
    }

    public void setRequestTimeout(Duration requestTimeout) {
        if (!requestTimeout.isPositive()) {
            throw new IllegalArgumentException("varde.ui.request-timeout must be > 0");
        }
        this.requestTimeout = requestTimeout;
    }

    public int getMaxConcurrentRequests() {
        return maxConcurrentRequests;
    }

    public void setMaxConcurrentRequests(int maxConcurrentRequests) {
        if (maxConcurrentRequests < 1) {
            throw new IllegalArgumentException("varde.ui.max-concurrent-requests must be >= 1");
        }
        this.maxConcurrentRequests = maxConcurrentRequests;
    }
}
