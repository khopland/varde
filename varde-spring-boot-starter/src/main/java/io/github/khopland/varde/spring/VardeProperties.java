package io.github.khopland.varde.spring;

import java.time.Duration;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Spring Boot configuration properties under {@code varde.*}.
 */
@ConfigurationProperties(prefix = "varde")
public class VardeProperties {

    private boolean enabled = true;
    private boolean autoStart = true;
    private @Nullable String nodeName;
    private boolean migrateSchema = true;
    private boolean managePartitions = true;
    private boolean listenNotifications = true;
    private Duration heartbeatInterval = Duration.ofSeconds(5);
    private Duration nodeLease = Duration.ofSeconds(30);
    private Duration shutdownDrainTimeout = Duration.ofSeconds(30);
    private int maxDbInFlight = 16;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isAutoStart() {
        return autoStart;
    }

    public void setAutoStart(boolean autoStart) {
        this.autoStart = autoStart;
    }

    public @Nullable String getNodeName() {
        return nodeName;
    }

    public void setNodeName(@Nullable String nodeName) {
        this.nodeName = nodeName;
    }

    public boolean isMigrateSchema() {
        return migrateSchema;
    }

    public void setMigrateSchema(boolean migrateSchema) {
        this.migrateSchema = migrateSchema;
    }

    public boolean isManagePartitions() {
        return managePartitions;
    }

    public void setManagePartitions(boolean managePartitions) {
        this.managePartitions = managePartitions;
    }

    public boolean isListenNotifications() {
        return listenNotifications;
    }

    public void setListenNotifications(boolean listenNotifications) {
        this.listenNotifications = listenNotifications;
    }

    public Duration getHeartbeatInterval() {
        return heartbeatInterval;
    }

    public void setHeartbeatInterval(Duration heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
    }

    public Duration getNodeLease() {
        return nodeLease;
    }

    public void setNodeLease(Duration nodeLease) {
        this.nodeLease = nodeLease;
    }

    public Duration getShutdownDrainTimeout() {
        return shutdownDrainTimeout;
    }

    public void setShutdownDrainTimeout(Duration shutdownDrainTimeout) {
        this.shutdownDrainTimeout = shutdownDrainTimeout;
    }

    public int getMaxDbInFlight() {
        return maxDbInFlight;
    }

    public void setMaxDbInFlight(int maxDbInFlight) {
        this.maxDbInFlight = maxDbInFlight;
    }
}
