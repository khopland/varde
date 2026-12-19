package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.workflow.WorkflowAdmin;
import io.github.khopland.varde.workflow.RunStatus;
import io.github.khopland.varde.workflow.VardeWorkflows;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.jspecify.annotations.Nullable;

/**
 * Micrometer {@link MeterBinder} exposing cached workflow run gauges for {@link VardeWorkflows}:
 * {@code varde.workflow.workflows}, {@code varde.workflow.runs} (tagged by {@code workflow} and {@code status}),
 * and {@code varde.workflow.runs.attention} (total {@link RunStatus#STUCK} and
 * {@link RunStatus#COMPENSATION_FAILED} runs that require operator intervention).
 *
 * <p>Run counts are refreshed on a daemon thread with a query timeout and adaptive backoff, like
 * {@link VardeQueueMetrics}, so scrapes only read memory. {@link #close()} stops the refresh thread.
 */
public final class VardeWorkflowMetrics implements MeterBinder, AutoCloseable {

    /** Number of registered workflows. */
    public static final String WORKFLOWS = "varde.workflow.workflows";
    /** Runs per {@code workflow} and {@code status}. */
    public static final String RUNS = "varde.workflow.runs";
    /** Runs in {@link RunStatus#STUCK} or {@link RunStatus#COMPENSATION_FAILED}. */
    public static final String RUNS_ATTENTION = "varde.workflow.runs.attention";

    private record Key(String workflow, RunStatus status) {}

    private record Snapshot(Map<Key, Long> counts, long attention) {}

    private final VardeWorkflows flows;
    private final Duration queryTimeout;
    private final BackgroundGaugeBinder<Key, Snapshot> binder;

    public VardeWorkflowMetrics(VardeWorkflows flows) {
        this(flows, VardeQueueMetrics.DEFAULT_REFRESH_INTERVAL);
    }

    /**
     * @param refreshInterval base interval between background refreshes; values below one second are raised to it
     */
    public VardeWorkflowMetrics(VardeWorkflows flows, Duration refreshInterval) {
        this(flows, refreshInterval, VardeQueueMetrics.DEFAULT_QUERY_TIMEOUT, VardeQueueMetrics.DEFAULT_BACKOFF_FACTOR,
            null);
    }

    private VardeWorkflowMetrics(
        VardeWorkflows flows,
        Duration refreshInterval,
        Duration queryTimeout,
        double backoffFactor,
        @Nullable Duration maxRefreshInterval
    ) {
        this.flows = Objects.requireNonNull(flows, "flows");
        this.queryTimeout = VardeFeedMetrics.checkQueryTimeout(queryTimeout);
        Duration interval = VardeFeedMetrics.backgroundInterval(refreshInterval);
        this.binder = new BackgroundGaugeBinder<>(
            "workflow",
            new WorkflowSource(),
            new Snapshot(Map.of(), 0L),
            interval,
            backoffFactor,
            maxRefreshInterval != null
                ? maxRefreshInterval
                : BackgroundGaugeBinder.maxDuration(VardeQueueMetrics.DEFAULT_MAX_REFRESH_INTERVAL, interval),
            System::nanoTime
        );
    }

    /** Creates a builder with configurable query timeout and adaptive backoff, like {@link VardeQueueMetrics#builder}. */
    public static Builder builder(VardeWorkflows flows) {
        return new Builder(flows);
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        binder.bindTo(registry);
    }

    /** Forces a snapshot refresh and registers gauges for any newly discovered workflow/status pairs. */
    public void refreshNow() {
        binder.refreshNow();
    }

    /** Duration of the most recent refresh attempt (zero before the first refresh). */
    public Duration lastRefreshDuration() {
        return binder.lastRefreshDuration();
    }

    /** Adaptive delay scheduled before the next background refresh. */
    public Duration nextRefreshDelay() {
        return binder.nextRefreshDelay();
    }

    /** Stops the background refresh thread; gauges keep the last snapshot. */
    @Override
    public void close() {
        binder.close();
    }

    private final class WorkflowSource implements BackgroundGaugeBinder.Source<Key, Snapshot> {

        @Override
        public @Nullable Snapshot load(Snapshot previous) {
            WorkflowAdmin admin = queryTimeout.isZero() ? flows.admin() : flows.admin().withQueryTimeout(queryTimeout);
            Map<Key, Long> counts = new LinkedHashMap<>();
            long attention = 0L;
            for (String wf : admin.registeredWorkflows()) {
                Map<RunStatus, Long> byStatus;
                try {
                    byStatus = admin.statusCounts(wf);
                } catch (IllegalStateException notBoundYet) {
                    return null;
                }
                for (Map.Entry<RunStatus, Long> e : byStatus.entrySet()) {
                    counts.put(new Key(wf, e.getKey()), e.getValue());
                    if (e.getKey() == RunStatus.STUCK || e.getKey() == RunStatus.COMPENSATION_FAILED) {
                        attention += e.getValue();
                    }
                }
            }
            return new Snapshot(Map.copyOf(counts), attention);
        }

        @Override
        public Collection<Key> keys(Snapshot snapshot) {
            return snapshot.counts().keySet();
        }

        @Override
        public void registerFixedGauges(MeterRegistry registry) {
            Gauge.builder(WORKFLOWS, flows, f -> f.admin().registeredWorkflows().size())
                .description("Number of registered Varde workflows")
                .strongReference(true)
                .register(registry);
            Gauge.builder(RUNS_ATTENTION, binder, b -> b.latest().attention())
                .description("Number of workflow runs in STUCK or COMPENSATION_FAILED requiring operator attention")
                .strongReference(true)
                .register(registry);
        }

        @Override
        public void registerGauges(MeterRegistry registry, Key key) {
            registerRunGauge(registry, key);
        }
    }

    private void registerRunGauge(MeterRegistry registry, Key key) {
        Gauge.builder(RUNS, binder, b -> b.latest().counts().getOrDefault(key, 0L))
            .tag("workflow", key.workflow())
            .tag("status", key.status().name().toLowerCase(Locale.ROOT))
            .description("Number of workflow runs in this status")
            .strongReference(true)
            .register(registry);
    }

    /** Builder for {@link VardeWorkflowMetrics}, with the same settings as {@link VardeQueueMetrics.Builder}. */
    public static final class Builder {
        private final VardeWorkflows flows;
        private Duration refreshInterval = VardeQueueMetrics.DEFAULT_REFRESH_INTERVAL;
        private Duration queryTimeout = VardeQueueMetrics.DEFAULT_QUERY_TIMEOUT;
        private double backoffFactor = VardeQueueMetrics.DEFAULT_BACKOFF_FACTOR;
        private @Nullable Duration maxRefreshInterval;

        private Builder(VardeWorkflows flows) {
            this.flows = Objects.requireNonNull(flows, "flows");
        }

        /** Base interval between background refreshes (default 10 s); values below one second are raised to it. */
        public Builder refreshInterval(Duration refreshInterval) {
            this.refreshInterval = Objects.requireNonNull(refreshInterval, "refreshInterval");
            return this;
        }

        /** Timeout for each refresh query (default 5 s; {@link Duration#ZERO} disables). */
        public Builder queryTimeout(Duration queryTimeout) {
            this.queryTimeout = Objects.requireNonNull(queryTimeout, "queryTimeout");
            return this;
        }

        /** Adaptive multiplier applied to the last refresh duration (default 4.0). */
        public Builder backoffFactor(double backoffFactor) {
            this.backoffFactor = backoffFactor;
            return this;
        }

        /** Upper bound for adaptive and failure backoff delays (default 5 m, or the refresh interval if longer). */
        public Builder maxRefreshInterval(Duration maxRefreshInterval) {
            this.maxRefreshInterval = Objects.requireNonNull(maxRefreshInterval, "maxRefreshInterval");
            return this;
        }

        public VardeWorkflowMetrics build() {
            return new VardeWorkflowMetrics(flows, refreshInterval, queryTimeout, backoffFactor, maxRefreshInterval);
        }
    }
}
