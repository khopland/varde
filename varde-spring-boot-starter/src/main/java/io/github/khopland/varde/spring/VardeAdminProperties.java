package io.github.khopland.varde.spring;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Spring MVC admin endpoint configuration under {@code varde.admin.*}. */
@ConfigurationProperties(prefix = "varde.admin")
public class VardeAdminProperties {
    /** Opt-in: mount {@link VardeAdminController} on the app's own Spring MVC dispatcher. */
    private boolean enabled = false;
    /** Base path for the Spring MVC admin controller (default {@code /varde/admin}). */
    private String path = "/varde/admin";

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
}
