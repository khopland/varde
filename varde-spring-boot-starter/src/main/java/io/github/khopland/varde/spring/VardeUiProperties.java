package io.github.khopland.varde.spring;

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
    private @Nullable String bearerToken;
    /**
     * Further hosts the dashboard is opened at, such as varde.example.com or 10.0.0.5:8085. Needed
     * behind a proxy, and to listen on every interface (0.0.0.0 or ::).
     */
    private List<String> allowedHosts = new ArrayList<>();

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

    public List<String> getAllowedHosts() {
        return allowedHosts;
    }

    public void setAllowedHosts(List<String> allowedHosts) {
        this.allowedHosts = allowedHosts != null ? new ArrayList<>(allowedHosts) : new ArrayList<>();
    }
}
