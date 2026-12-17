package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.flow.FlowAdmin;
import io.github.khopland.varde.flow.RunStatus;
import io.github.khopland.varde.flow.VardeFlows;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Micrometer {@link MeterBinder} exposing cached workflow run gauges for {@link VardeFlows}:
 * {@code varde.flow.workflows}, {@code varde.flow.runs} (tagged by {@code workflow} and {@code status}),
 * and {@code varde.flow.runs.attention} (total {@link RunStatus#STUCK} and
 * {@link RunStatus#COMPENSATION_FAILED} runs that require operator intervention).
 */
public final class VardeFlowMetrics implements MeterBinder {

    private static final Logger log = LoggerFactory.getLogger(VardeFlowMetrics.class);

    private record Key(String workflow, RunStatus status) {}

    private record Snapshot(boolean initialized, long fetchedNanos, Map<Key, Long> counts, long attention) {}

    private final VardeFlows flows;
    private final long refreshIntervalNanos;
    private final Object refreshLock = new Object();
    private final AtomicReference<Snapshot> cache = new AtomicReference<>(new Snapshot(false, 0L, Map.of(), 0L));
    private final List<MeterRegistry> registries = new CopyOnWriteArrayList<>();
    private final Map<MeterRegistry, Set<Key>> registeredByRegistry = new ConcurrentHashMap<>();
    private final Set<Key> knownKeys = ConcurrentHashMap.newKeySet();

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
        Objects.requireNonNull(registry, "registry");
        synchronized (refreshLock) {
            if (registeredByRegistry.putIfAbsent(registry, ConcurrentHashMap.newKeySet()) != null) {
                return;
            }
            registries.add(registry);
            Gauge.builder("varde.flow.workflows", this, m -> {
                    m.refreshIfStale();
                    return m.flows.admin().registeredWorkflows().size();
                })
                .description("Number of registered Varde workflows")
                .strongReference(true)
                .register(registry);
            Gauge.builder("varde.flow.runs.attention", this, m -> {
                    m.refreshIfStale();
                    return m.cache.get().attention();
                })
                .description("Number of workflow runs in STUCK or COMPENSATION_FAILED requiring operator attention")
                .strongReference(true)
                .register(registry);
            for (Key key : knownKeys) {
                registerRunGauge(registry, key);
            }
            refreshLocked();
        }
    }

    private void refreshIfStale() {
        Snapshot snap = cache.get();
        if (snap.initialized() && (System.nanoTime() - snap.fetchedNanos()) < refreshIntervalNanos) {
            return;
        }
        synchronized (refreshLock) {
            snap = cache.get();
            if (snap.initialized() && (System.nanoTime() - snap.fetchedNanos()) < refreshIntervalNanos) {
                return;
            }
            refreshLocked();
        }
    }

    /** Forces a snapshot refresh and registers gauges for any newly discovered workflow/status pairs. */
    public void refresh() {
        synchronized (refreshLock) {
            refreshLocked();
        }
    }

    private void refreshLocked() {
        FlowAdmin admin = flows.admin();
        List<String> workflows = admin.registeredWorkflows();
        Map<Key, Long> counts = new LinkedHashMap<>();
        long attention = 0L;
        try {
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
                    knownKeys.add(key);
                    registerRunGaugeAcrossRegistries(key);
                    if (e.getKey() == RunStatus.STUCK || e.getKey() == RunStatus.COMPENSATION_FAILED) {
                        attention += e.getValue();
                    }
                }
            }
            cache.set(new Snapshot(true, System.nanoTime(), Map.copyOf(counts), attention));
        } catch (RuntimeException e) {
            Snapshot prev = cache.get();
            cache.set(new Snapshot(true, System.nanoTime(), prev.counts(), prev.attention()));
            log.debug("Failed to refresh Varde flow gauges: {}", e.getMessage());
        }
    }

    private void registerRunGaugeAcrossRegistries(Key key) {
        for (MeterRegistry registry : registries) {
            registerRunGauge(registry, key);
        }
    }

    private void registerRunGauge(MeterRegistry registry, Key key) {
        Set<Key> regKeys = registeredByRegistry.get(registry);
        if (regKeys == null || !regKeys.add(key)) {
            return;
        }
        Gauge.builder("varde.flow.runs", this, m -> {
                m.refreshIfStale();
                return m.cache.get().counts().getOrDefault(key, 0L);
            })
            .tag("workflow", key.workflow())
            .tag("status", key.status().name().toLowerCase(Locale.ROOT))
            .description("Number of workflow runs in this status")
            .strongReference(true)
            .register(registry);
    }
}
