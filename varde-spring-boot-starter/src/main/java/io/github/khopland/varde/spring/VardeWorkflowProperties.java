package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

/** Configuration properties for {@code varde-workflow} under {@code varde.workflow.*}. */
@ConfigurationProperties(prefix = "varde.workflow")
public class VardeWorkflowProperties {
    private boolean enabled = true;
    private @Nullable Boolean migrateSchema;
    private Duration runPruneInterval = Duration.ofHours(1);
    private final WorkflowOverride defaults = new WorkflowOverride();
    private final Map<String, WorkflowOverride> workflows = new LinkedHashMap<>();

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

    public boolean resolveMigrateSchema(boolean fallback) {
        return migrateSchema != null ? migrateSchema : fallback;
    }

    public Duration getRunPruneInterval() {
        return runPruneInterval;
    }

    public void setRunPruneInterval(Duration runPruneInterval) {
        this.runPruneInterval = runPruneInterval;
    }

    public WorkflowOverride getDefaults() {
        return defaults;
    }

    public Map<String, WorkflowOverride> getWorkflows() {
        return workflows;
    }

    /** Per-workflow option overrides under {@code varde.workflow.defaults.*} and {@code varde.workflow.workflows.<name>.*}. */
    public static final class WorkflowOverride {
        private @Nullable Integer concurrency;
        private @Nullable Integer batchSize;
        private @Nullable Integer stepConcurrency;
        private @Nullable Duration activationDeadline;
        private @Nullable Duration retention;
        private @Nullable Integer version;
        private @Nullable String keyUniqueness;
        private @Nullable Duration keyUniquenessDuration;
        @NestedConfigurationProperty
        private final VardeProperties.RetryOverride retry = new VardeProperties.RetryOverride();

        public @Nullable Integer getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(@Nullable Integer concurrency) {
            this.concurrency = concurrency;
        }

        public @Nullable Integer getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(@Nullable Integer batchSize) {
            this.batchSize = batchSize;
        }

        public @Nullable Integer getStepConcurrency() {
            return stepConcurrency;
        }

        public void setStepConcurrency(@Nullable Integer stepConcurrency) {
            this.stepConcurrency = stepConcurrency;
        }

        public @Nullable Duration getActivationDeadline() {
            return activationDeadline;
        }

        public void setActivationDeadline(@Nullable Duration activationDeadline) {
            this.activationDeadline = activationDeadline;
        }

        public @Nullable Duration getRetention() {
            return retention;
        }

        public void setRetention(@Nullable Duration retention) {
            this.retention = retention;
        }

        public @Nullable Integer getVersion() {
            return version;
        }

        public void setVersion(@Nullable Integer version) {
            this.version = version;
        }

        public @Nullable String getKeyUniqueness() {
            return keyUniqueness;
        }

        public void setKeyUniqueness(@Nullable String keyUniqueness) {
            this.keyUniqueness = keyUniqueness;
        }

        public @Nullable Duration getKeyUniquenessDuration() {
            return keyUniquenessDuration;
        }

        public void setKeyUniquenessDuration(@Nullable Duration keyUniquenessDuration) {
            this.keyUniquenessDuration = keyUniquenessDuration;
        }

        public VardeProperties.RetryOverride getRetry() {
            return retry;
        }
    }
}
