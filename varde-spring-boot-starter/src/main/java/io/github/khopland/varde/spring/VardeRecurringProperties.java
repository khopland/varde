package io.github.khopland.varde.spring;



import org.springframework.boot.context.properties.ConfigurationProperties;

/** Configuration properties for {@code varde-recurring} under {@code varde.recurring.*}. */
@ConfigurationProperties(prefix = "varde.recurring")
public class VardeRecurringProperties {
    private boolean enabled = true;
    private boolean pruneUnregistered = false;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isPruneUnregistered() {
        return pruneUnregistered;
    }

    public void setPruneUnregistered(boolean pruneUnregistered) {
        this.pruneUnregistered = pruneUnregistered;
    }
}
