package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.jetbrains.annotations.ApiStatus;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Spring Boot configuration properties for {@code varde-concurrency}'s
 * {@link io.github.khopland.varde.concurrency.PoolBackpressure} extension under
 * {@code varde.pool-backpressure.*}.
 */
@ApiStatus.Experimental
@ConfigurationProperties(prefix = "varde.pool-backpressure")
public class VardePoolBackpressureProperties {

    /** Enable automatic DB connection-pool headroom protection (default {@code false}). */
    private boolean enabled = false;

    /** Extension name shown in logs, metrics, and {@code Varde.health()} (default {@code pool-backpressure}). */
    private String name = "pool-backpressure";

    /** Optional list of topic names to shed under pool pressure (mutually exclusive with {@code exclude-topics}). */
    private List<String> includeTopics = new ArrayList<>();

    /** Optional list of urgent topic names excluded from shedding (mutually exclusive with {@code include-topics}). */
    private List<String> excludeTopics = new ArrayList<>();

    /** Pool active/max fraction at or above which shedding engages (default {@code 0.75}). */
    private double maxUtilization = 0.75;

    /** Pool active/max fraction at or below which shedding clears (defaults to {@code maxUtilization - 0.10}). */
    private @Nullable Double resumeUtilization;

    /** Recent connection-wait duration at or above which shedding engages immediately (default {@code 100ms}). */
    private Duration maxWait = Duration.ofMillis(100);

    /** Maximum in-flight tasks allowed per topic while shedding ({@code 0} defers all claims). */
    private int floorConcurrency = 0;

    /** Delay returned in {@code ClaimPermit.defer} while shedding (default {@code 200ms}). */
    private Duration deferDelay = Duration.ofMillis(200);

    /** Maximum continuous shedding duration before allowing 1 trickle task per topic ({@code 0} disables). */
    private Duration maxShedDuration = Duration.ofSeconds(30);

    /** Optional background probe interval that wakes deferred topics early when pool pressure clears. */
    private @Nullable Duration probeInterval;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public List<String> getIncludeTopics() {
        return includeTopics;
    }

    public void setIncludeTopics(List<String> includeTopics) {
        this.includeTopics = new ArrayList<>(includeTopics);
    }

    public List<String> getExcludeTopics() {
        return excludeTopics;
    }

    public void setExcludeTopics(List<String> excludeTopics) {
        this.excludeTopics = new ArrayList<>(excludeTopics);
    }

    public double getMaxUtilization() {
        return maxUtilization;
    }

    public void setMaxUtilization(double maxUtilization) {
        this.maxUtilization = maxUtilization;
    }

    public @Nullable Double getResumeUtilization() {
        return resumeUtilization;
    }

    public void setResumeUtilization(@Nullable Double resumeUtilization) {
        this.resumeUtilization = resumeUtilization;
    }

    public Duration getMaxWait() {
        return maxWait;
    }

    public void setMaxWait(Duration maxWait) {
        this.maxWait = maxWait;
    }

    public int getFloorConcurrency() {
        return floorConcurrency;
    }

    public void setFloorConcurrency(int floorConcurrency) {
        this.floorConcurrency = floorConcurrency;
    }

    public Duration getDeferDelay() {
        return deferDelay;
    }

    public void setDeferDelay(Duration deferDelay) {
        this.deferDelay = deferDelay;
    }

    public Duration getMaxShedDuration() {
        return maxShedDuration;
    }

    public void setMaxShedDuration(Duration maxShedDuration) {
        this.maxShedDuration = maxShedDuration;
    }

    public @Nullable Duration getProbeInterval() {
        return probeInterval;
    }

    public void setProbeInterval(@Nullable Duration probeInterval) {
        this.probeInterval = probeInterval;
    }
}
