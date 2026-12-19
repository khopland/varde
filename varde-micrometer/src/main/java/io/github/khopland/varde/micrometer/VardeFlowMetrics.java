package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.flow.FlowAdmin;
import io.github.khopland.varde.flow.RunStatus;
import io.github.khopland.varde.flow.VardeFlows;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.jspecify.annotations.Nullable;

/**
 * Micrometer {@link MeterBinder} exposing cached workflow run gauges for {@link VardeFlows}:
 * {@code varde.flow.workflows}, {@code varde.flow.runs} (tagged by {@code workflow} and {@code status}),
 * and {@code varde.flow.runs.attention} (total {@link RunStatus#STUCK} and
 * {@link RunStatus#COMPENSATION_FAILED} runs that require operator intervention).
 *
 * <p>Run counts are refreshed on a daemon thread with a query timeout and adaptive backoff, like
 * {@link VardeQueueMetrics}, so scrapes only read memory. {@link #close()} stops the refresh thread.
 */
public final class VardeFlowMetrics implements MeterBinder, AutoCloseable {

    private record Key(String workflow, RunStatus status) {}

    private record Snapshot(Map<Key, Long> counts, long attention) {}

    private final VardeFlows flows;
    private final BackgroundGaugeBinder<Key, Snapshot> binder;

    public VardeFlowMetrics(VardeFlows flows) {
        this(flows, VardeQueueMetrics.DEFAULT_REFRESH_INTERVAL);
    }

    /**
     * @param refreshInterval base interval between background refreshes; values below one second are raised to it
     */
    public VardeFlowMetrics(VardeFlows flows, Duration refreshInterval) {
        this.flows = Objects.requireNonNull(flows, "flows");
        Duration interval = VardeFeedMetrics.backgroundInterval(refreshInterval);
        this.binder = new BackgroundGaugeBinder<>(
            "flow",
            new FlowSource(),
            new Snapshot(Map.of(), 0L),
            interval,
            VardeQueueMetrics.DEFAULT_BACKOFF_FACTOR,
            BackgroundGaugeBinder.maxDuration(VardeQueueMetrics.DEFAULT_MAX_REFRESH_INTERVAL, interval),
            System::nanoTime
        );
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        binder.bindTo(registry);
    }

    /** Forces a snapshot refresh and registers gauges for any newly discovered workflow/status pairs. */
    public void refresh() {
        binder.refreshNow();
    }

    /** Stops the background refresh thread; gauges keep the last snapshot. */
    @Override
    public void close() {
        binder.close();
    }

    private final class FlowSource implements BackgroundGaugeBinder.Source<Key, Snapshot> {

        @Override
        public @Nullable Snapshot load(Snapshot previous) {
            FlowAdmin admin = flows.admin().withQueryTimeout(VardeQueueMetrics.DEFAULT_QUERY_TIMEOUT);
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
            Gauge.builder("varde.flow.workflows", flows, f -> f.admin().registeredWorkflows().size())
                .description("Number of registered Varde workflows")
                .strongReference(true)
                .register(registry);
            Gauge.builder("varde.flow.runs.attention", binder, b -> b.latest().attention())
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
        Gauge.builder("varde.flow.runs", binder, b -> b.latest().counts().getOrDefault(key, 0L))
            .tag("workflow", key.workflow())
            .tag("status", key.status().name().toLowerCase(Locale.ROOT))
            .description("Number of workflow runs in this status")
            .strongReference(true)
            .register(registry);
    }
}
