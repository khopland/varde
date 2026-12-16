package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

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
 */
public final class VardeFlowMetrics implements MeterBinder {

    private record Key(String workflow, RunStatus status) {}

    private record Snapshot(long fetchedNanos, Map<Key, Long> counts, long attention) {}

    private final VardeFlows flows;
    private final long refreshIntervalNanos;
    private final AtomicReference<Snapshot> cache = new AtomicReference<>(new Snapshot(0L, Map.of(), 0L));
    private final Set<Key> registered = ConcurrentHashMap.newKeySet();
    private volatile @Nullable MeterRegistry boundRegistry;

    public VardeFlowMetrics(VardeFlows flows) {
        this(flows, Duration.ofSeconds(10));
    }

    public VardeFlowMetrics(VardeFlows flows, Duration refreshInterval) {
        this.flows = Objects.requireNonNull(flows, "flows");
        Objects.requireNonNull(refreshInterval, "refreshInterval");
        if (refreshInterval.isNegative()) {
            throw new IllegalArgumentException("refreshInterval must be >= 0");
        }
        this.refreshIntervalNanos = refreshInterval.toNanos();
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        this.boundRegistry = Objects.requireNonNull(registry, "registry");
        Gauge.builder("varde.flow.workflows", this, m -> {
                m.refreshIfStale();
                return m.flows.admin().registeredWorkflows().size();
            })
            .description("Number of registered Varde workflows")
            .register(registry);
        Gauge.builder("varde.flow.runs.attention", this, m -> {
                m.refreshIfStale();
                return m.cache.get().attention();
            })
            .description("Number of workflow runs in STUCK or COMPENSATION_FAILED requiring operator attention")
            .register(registry);
        refresh();
    }

    private void refreshIfStale() {
        Snapshot snap = cache.get();
        if (snap.fetchedNanos() == 0L || (System.nanoTime() - snap.fetchedNanos()) >= refreshIntervalNanos) {
            refresh();
        }
    }

    /** Forces a snapshot refresh and registers gauges for any newly discovered workflow/status pairs. */
    public void refresh() {
        FlowAdmin admin = flows.admin();
        List<String> workflows = admin.registeredWorkflows();
        Map<Key, Long> counts = new LinkedHashMap<>();
        long attention = 0L;
        for (String wf : workflows) {
            Map<RunStatus, Long> byStatus;
            try {
                byStatus = admin.statusCounts(wf);
            } catch (IllegalStateException notBoundYet) {
                return;
            }
            for (Map.Entry<RunStatus, Long> e : byStatus.entrySet()) {
                Key key = new Key(wf, e.getKey());
                counts.put(key, e.getValue());
                registerRunGauge(key);
                if (e.getKey() == RunStatus.STUCK || e.getKey() == RunStatus.COMPENSATION_FAILED) {
                    attention += e.getValue();
                }
            }
        }
        cache.set(new Snapshot(System.nanoTime(), Map.copyOf(counts), attention));
    }

    private void registerRunGauge(Key key) {
        MeterRegistry registry = boundRegistry;
        if (registry == null || !registered.add(key)) {
            return;
        }
        Gauge.builder("varde.flow.runs", this, m -> {
                m.refreshIfStale();
                return m.cache.get().counts().getOrDefault(key, 0L);
            })
            .tag("workflow", key.workflow())
            .tag("status", key.status().name().toLowerCase(Locale.ROOT))
            .description("Number of workflow runs in this status")
            .register(registry);
    }
}
