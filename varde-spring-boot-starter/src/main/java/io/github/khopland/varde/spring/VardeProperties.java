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
    private int maxPayloadBytes = 0;
    private boolean dedicatedHeartbeatPool = true;
    private final Ui ui = new Ui();
    private final Recurring recurring = new Recurring();

    public boolean isDedicatedHeartbeatPool() {
        return dedicatedHeartbeatPool;
    }

    public void setDedicatedHeartbeatPool(boolean dedicatedHeartbeatPool) {
        this.dedicatedHeartbeatPool = dedicatedHeartbeatPool;
    }

    public Ui getUi() {
        return ui;
    }

    public Recurring getRecurring() {
        return recurring;
    }

    public static final class Ui {
        private boolean enabled = false;
        private String host = "127.0.0.1";
        private int port = 8085;
        private @Nullable String bearerToken;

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
    }

    public static final class Recurring {
        private boolean enabled = true;
        private @Nullable Boolean migrateSchema;
        private boolean pruneUnregistered = false;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public @Nullable Boolean getMigrateSchema() {
            return migrateSchema;
        }

        public void setMigrateSchema(@Nullable Boolean migrateSchema) {
            this.migrateSchema = migrateSchema;
        }

        public boolean resolveMigrateSchema(boolean globalDefault) {
            return migrateSchema != null ? migrateSchema : globalDefault;
        }

        public boolean isPruneUnregistered() {
            return pruneUnregistered;
        }

        public void setPruneUnregistered(boolean pruneUnregistered) {
            this.pruneUnregistered = pruneUnregistered;
        }
    }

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
        if (maxDbInFlight < 1) {
            throw new IllegalArgumentException("varde.max-db-in-flight must be >= 1");
        }
        this.maxDbInFlight = maxDbInFlight;
    }

    public int getMaxPayloadBytes() {
        return maxPayloadBytes;
    }

    public void setMaxPayloadBytes(int maxPayloadBytes) {
        if (maxPayloadBytes < 0) {
            throw new IllegalArgumentException("varde.max-payload-bytes must be >= 0");
        }
        this.maxPayloadBytes = maxPayloadBytes;
    }
}
