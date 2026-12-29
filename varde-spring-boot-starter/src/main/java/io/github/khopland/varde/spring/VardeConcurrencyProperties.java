package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Spring Boot configuration properties for {@code varde-concurrency}'s
 * {@link io.github.khopland.varde.concurrency.AdaptiveConcurrency} extension under
 * {@code varde.concurrency.*}.
 */
@ConfigurationProperties(prefix = "varde.concurrency")
public class VardeConcurrencyProperties {

    /** Enable the auto-configured {@code AdaptiveConcurrency} extension (default {@code false}). */
    private boolean enabled = false;

    /** Extension name shown in logs, metrics, and {@code Varde.health()} (default {@code adaptive-concurrency}). */
    private String name = "adaptive-concurrency";

    /** Topic names this limiter applies to (empty means all worker topics on this node). */
    private List<String> topics = new ArrayList<>();

    /** Share one adaptive concurrency budget across all matching topics on this node. */
    private boolean shared = false;

    /** Minimum concurrency floor (default {@code 1}). */
    private int minConcurrency = 1;

    /** Optional per-node maximum concurrency ceiling (defaults to each topic's configured concurrency). */
    private @Nullable Integer maxConcurrency;

    /** Optional initial concurrency limit (defaults to {@code clamp(4, minConcurrency, maxConcurrency)}). */
    private @Nullable Integer initialConcurrency;

    /** Optional soft cluster-wide concurrency cap partitioned fairly across live nodes. */
    private @Nullable Integer globalMaxConcurrency;

    /** How often live cluster membership is refreshed when {@code global-max-concurrency} is set. */
    private Duration nodeRefreshInterval = Duration.ofSeconds(5);

    /** Multiplicative decrease factor applied on backpressure, in {@code (0.0, 1.0)}. */
    private double backoffRatio = 0.7;

    /** Additive increase per full window of healthy completions. */
    private double additiveIncrease = 1.0;

    /** Minimum fraction of current limit in flight required before healthy completions grow the limit. */
    private double minUtilizationToGrow = 0.5;

    /** Cooldown after a multiplicative drop preventing repeated wave drops and premature ramp-up. */
    private Duration backoffCooldown = Duration.ofSeconds(1);

    /** Maximum claim pause applied when honoring {@code Decision.Retry#retryAfter()}. */
    private Duration maxBackoffPause = Duration.ofSeconds(5);

    /** Whether positive {@code Decision.Retry#retryAfter()} delays pause new claims. */
    private boolean honorRetryAfter = true;

    /** Defer delay when all adaptive permits are currently in flight. */
    private Duration deferDelay = Duration.ofMillis(100);

    /** Enable opt-in short-EWMA vs long-EWMA latency throttling (default {@code false}: plain AIMD). */
    private boolean latencyControlEnabled = false;

    /** Ratio {@code shortRtt / longRtt} above which opt-in latency control trims concurrency. */
    private double latencyTolerance = 2.0;

    /** Ratio {@code shortRtt / longRtt} above which opt-in latency control holds steady. */
    private double latencyHoldThreshold = 1.5;

    /** EWMA smoothing factor for short-window RTT, in {@code (0.0, 1.0]}. */
    private double latencySmoothing = 0.25;

    /** EWMA smoothing factor for long-window baseline RTT, in {@code (0.0, latencySmoothing)}. */
    private double longLatencySmoothing = 0.02;

    /** Minimum healthy latency samples before opt-in latency trimming activates. */
    private int minLatencySamples = 20;

    /** Minimum long-window RTT below which latency ratios are ignored as timer noise. */
    private Duration minLatencyFloor = Duration.ofMillis(1);

    /** Minimum fraction of tasks in a batch that must fail with backpressure causes to drop concurrency. */
    private double batchBackpressureThreshold = 0.5;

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

    public List<String> getTopics() {
        return topics;
    }

    public void setTopics(List<String> topics) {
        this.topics = new ArrayList<>(topics);
    }

    public boolean isShared() {
        return shared;
    }

    public void setShared(boolean shared) {
        this.shared = shared;
    }

    public int getMinConcurrency() {
        return minConcurrency;
    }

    public void setMinConcurrency(int minConcurrency) {
        this.minConcurrency = minConcurrency;
    }

    public @Nullable Integer getMaxConcurrency() {
        return maxConcurrency;
    }

    public void setMaxConcurrency(@Nullable Integer maxConcurrency) {
        this.maxConcurrency = maxConcurrency;
    }

    public @Nullable Integer getInitialConcurrency() {
        return initialConcurrency;
    }

    public void setInitialConcurrency(@Nullable Integer initialConcurrency) {
        this.initialConcurrency = initialConcurrency;
    }

    public @Nullable Integer getGlobalMaxConcurrency() {
        return globalMaxConcurrency;
    }

    public void setGlobalMaxConcurrency(@Nullable Integer globalMaxConcurrency) {
        this.globalMaxConcurrency = globalMaxConcurrency;
    }

    public Duration getNodeRefreshInterval() {
        return nodeRefreshInterval;
    }

    public void setNodeRefreshInterval(Duration nodeRefreshInterval) {
        this.nodeRefreshInterval = nodeRefreshInterval;
    }

    public double getBackoffRatio() {
        return backoffRatio;
    }

    public void setBackoffRatio(double backoffRatio) {
        this.backoffRatio = backoffRatio;
    }

    public double getAdditiveIncrease() {
        return additiveIncrease;
    }

    public void setAdditiveIncrease(double additiveIncrease) {
        this.additiveIncrease = additiveIncrease;
    }

    public double getMinUtilizationToGrow() {
        return minUtilizationToGrow;
    }

    public void setMinUtilizationToGrow(double minUtilizationToGrow) {
        this.minUtilizationToGrow = minUtilizationToGrow;
    }

    public Duration getBackoffCooldown() {
        return backoffCooldown;
    }

    public void setBackoffCooldown(Duration backoffCooldown) {
        this.backoffCooldown = backoffCooldown;
    }

    public Duration getMaxBackoffPause() {
        return maxBackoffPause;
    }

    public void setMaxBackoffPause(Duration maxBackoffPause) {
        this.maxBackoffPause = maxBackoffPause;
    }

    public boolean isHonorRetryAfter() {
        return honorRetryAfter;
    }

    public void setHonorRetryAfter(boolean honorRetryAfter) {
        this.honorRetryAfter = honorRetryAfter;
    }

    public Duration getDeferDelay() {
        return deferDelay;
    }

    public void setDeferDelay(Duration deferDelay) {
        this.deferDelay = deferDelay;
    }

    public boolean isLatencyControlEnabled() {
        return latencyControlEnabled;
    }

    public void setLatencyControlEnabled(boolean latencyControlEnabled) {
        this.latencyControlEnabled = latencyControlEnabled;
    }

    public double getLatencyTolerance() {
        return latencyTolerance;
    }

    public void setLatencyTolerance(double latencyTolerance) {
        this.latencyTolerance = latencyTolerance;
    }

    public double getLatencyHoldThreshold() {
        return latencyHoldThreshold;
    }

    public void setLatencyHoldThreshold(double latencyHoldThreshold) {
        this.latencyHoldThreshold = latencyHoldThreshold;
    }

    public double getLatencySmoothing() {
        return latencySmoothing;
    }

    public void setLatencySmoothing(double latencySmoothing) {
        this.latencySmoothing = latencySmoothing;
    }

    public double getLongLatencySmoothing() {
        return longLatencySmoothing;
    }

    public void setLongLatencySmoothing(double longLatencySmoothing) {
        this.longLatencySmoothing = longLatencySmoothing;
    }

    public int getMinLatencySamples() {
        return minLatencySamples;
    }

    public void setMinLatencySamples(int minLatencySamples) {
        this.minLatencySamples = minLatencySamples;
    }

    public Duration getMinLatencyFloor() {
        return minLatencyFloor;
    }

    public void setMinLatencyFloor(Duration minLatencyFloor) {
        this.minLatencyFloor = minLatencyFloor;
    }

    public double getBatchBackpressureThreshold() {
        return batchBackpressureThreshold;
    }

    public void setBatchBackpressureThreshold(double batchBackpressureThreshold) {
        this.batchBackpressureThreshold = batchBackpressureThreshold;
    }
}
