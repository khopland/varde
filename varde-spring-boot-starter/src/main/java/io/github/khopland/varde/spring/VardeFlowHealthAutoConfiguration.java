package io.github.khopland.varde.spring;

import io.github.khopland.varde.flow.VardeFlows;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.context.annotation.Bean;

/**
 * Registers {@link VardeFlowHealthIndicator} when Actuator health support and {@code varde-flow} are on the
 * classpath.
 */
@AutoConfiguration(after = {VardeAutoConfiguration.class, VardeFlowAutoConfiguration.class})
@ConditionalOnClass({AbstractHealthIndicator.class, VardeFlows.class})
@ConditionalOnBean(VardeFlows.class)
public class VardeFlowHealthAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(VardeFlowHealthIndicator.class)
    public VardeFlowHealthIndicator vardeFlowHealthIndicator(VardeFlows flows) {
        return new VardeFlowHealthIndicator(flows);
    }
}
