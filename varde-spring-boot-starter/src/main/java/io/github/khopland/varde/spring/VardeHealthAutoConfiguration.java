package io.github.khopland.varde.spring;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.workflow.VardeWorkflows;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.context.annotation.Bean;

/**
 * Registers the Actuator health indicators: {@link VardeHealthIndicator} for the engine, and
 * {@link VardeFeedHealthIndicator} and {@link VardeWorkflowHealthIndicator} when {@code varde-feed} and
 * {@code varde-workflow} are in use.
 *
 * <p>The nested classes carry no {@code @Configuration}, so component scanning of this package never picks them up
 * ahead of the auto-configurations whose beans they need.
 */
@AutoConfiguration(after = {VardeAutoConfiguration.class, VardeFeedAutoConfiguration.class, VardeWorkflowAutoConfiguration.class})
@ConditionalOnClass(AbstractHealthIndicator.class)
public class VardeHealthAutoConfiguration {

    static class Engine {
        @Bean
        @ConditionalOnBean(Varde.class)
        @ConditionalOnMissingBean(VardeHealthIndicator.class)
        VardeHealthIndicator vardeHealthIndicator(Varde varde) {
            return new VardeHealthIndicator(varde);
        }
    }

    @ConditionalOnClass(VardeFeeds.class)
    static class Feeds {
        @Bean
        @ConditionalOnBean(VardeFeeds.class)
        @ConditionalOnMissingBean(VardeFeedHealthIndicator.class)
        VardeFeedHealthIndicator vardeFeedHealthIndicator(VardeFeeds feeds) {
            return new VardeFeedHealthIndicator(feeds);
        }
    }

    @ConditionalOnClass(VardeWorkflows.class)
    static class Flows {
        @Bean
        @ConditionalOnBean(VardeWorkflows.class)
        @ConditionalOnMissingBean(VardeWorkflowHealthIndicator.class)
        VardeWorkflowHealthIndicator vardeWorkflowHealthIndicator(VardeWorkflows flows) {
            return new VardeWorkflowHealthIndicator(flows);
        }
    }
}
