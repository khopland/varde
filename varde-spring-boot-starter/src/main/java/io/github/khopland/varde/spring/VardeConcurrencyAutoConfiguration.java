package io.github.khopland.varde.spring;

import io.github.khopland.varde.concurrency.AdaptiveConcurrency;
import io.github.khopland.varde.concurrency.PoolBackpressure;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;

/**
 * Spring Boot 4 auto-configuration for {@code varde-concurrency}: registers
 * {@link PoolBackpressure} when {@code varde.pool-backpressure.enabled=true} and
 * {@link AdaptiveConcurrency} when {@code varde.concurrency.enabled=true}.
 */
@AutoConfiguration(before = VardeAutoConfiguration.class)
@ConditionalOnClass({AdaptiveConcurrency.class, PoolBackpressure.class})
@EnableConfigurationProperties({VardeConcurrencyProperties.class, VardePoolBackpressureProperties.class})
public class VardeConcurrencyAutoConfiguration {

    @Bean
    @Order(Ordered.HIGHEST_PRECEDENCE + 100)
    @ConditionalOnProperty(prefix = "varde.pool-backpressure", name = "enabled", havingValue = "true")
    @ConditionalOnMissingBean(PoolBackpressure.class)
    public PoolBackpressure vardePoolBackpressure(VardePoolBackpressureProperties properties) {
        if (!properties.getIncludeTopics().isEmpty() && !properties.getExcludeTopics().isEmpty()) {
            throw new IllegalArgumentException(
                "Configure either varde.pool-backpressure.include-topics or exclude-topics, not both");
        }
        PoolBackpressure.Builder builder = PoolBackpressure.builder()
            .name(properties.getName())
            .maxUtilization(properties.getMaxUtilization())
            .maxWait(properties.getMaxWait())
            .floorConcurrency(properties.getFloorConcurrency())
            .deferDelay(properties.getDeferDelay())
            .maxShedDuration(properties.getMaxShedDuration());
        if (properties.getResumeUtilization() != null) {
            builder.resumeUtilization(properties.getResumeUtilization());
        }
        if (properties.getProbeInterval() != null) {
            builder.probeInterval(properties.getProbeInterval());
        }
        if (!properties.getIncludeTopics().isEmpty()) {
            builder.topicNames(properties.getIncludeTopics().toArray(String[]::new));
        } else if (!properties.getExcludeTopics().isEmpty()) {
            builder.excludeTopicNames(properties.getExcludeTopics().toArray(String[]::new));
        }
        return builder.build();
    }

    @Bean
    @Order(Ordered.HIGHEST_PRECEDENCE + 200)
    @ConditionalOnProperty(prefix = "varde.concurrency", name = "enabled", havingValue = "true")
    @ConditionalOnMissingBean(AdaptiveConcurrency.class)
    public AdaptiveConcurrency vardeAdaptiveConcurrency(VardeConcurrencyProperties properties) {
        AdaptiveConcurrency.Builder builder = AdaptiveConcurrency.builder()
            .name(properties.getName())
            .minConcurrency(properties.getMinConcurrency())
            .nodeRefreshInterval(properties.getNodeRefreshInterval())
            .backoffRatio(properties.getBackoffRatio())
            .additiveIncrease(properties.getAdditiveIncrease())
            .minUtilizationToGrow(properties.getMinUtilizationToGrow())
            .backoffCooldown(properties.getBackoffCooldown())
            .maxBackoffPause(properties.getMaxBackoffPause())
            .honorRetryAfter(properties.isHonorRetryAfter())
            .deferDelay(properties.getDeferDelay())
            .latencyControl(properties.isLatencyControlEnabled())
            .latencyTolerance(properties.getLatencyTolerance())
            .latencyHoldThreshold(properties.getLatencyHoldThreshold())
            .latencySmoothing(properties.getLatencySmoothing())
            .longLatencySmoothing(properties.getLongLatencySmoothing())
            .minLatencySamples(properties.getMinLatencySamples())
            .minLatencyFloor(properties.getMinLatencyFloor())
            .batchBackpressureThreshold(properties.getBatchBackpressureThreshold());
        if (!properties.getTopics().isEmpty()) {
            builder.topicNames(properties.getTopics().toArray(String[]::new));
        }
        if (properties.isShared()) {
            builder.shared();
        }
        if (properties.getMaxConcurrency() != null) {
            builder.maxConcurrency(properties.getMaxConcurrency());
        }
        if (properties.getInitialConcurrency() != null) {
            builder.initialConcurrency(properties.getInitialConcurrency());
        }
        if (properties.getGlobalMaxConcurrency() != null) {
            builder.globalMaxConcurrency(properties.getGlobalMaxConcurrency());
        }
        return builder.build();
    }
}
