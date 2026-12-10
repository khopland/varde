package io.github.khopland.varde.spring;

import io.github.khopland.varde.Varde;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.context.annotation.Bean;

/**
 * Registers {@link VardeHealthIndicator} when Spring Boot Actuator health support is on the classpath.
 */
@AutoConfiguration(after = VardeAutoConfiguration.class)
@ConditionalOnClass(AbstractHealthIndicator.class)
@ConditionalOnBean(Varde.class)
public class VardeHealthAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(VardeHealthIndicator.class)
    public VardeHealthIndicator vardeHealthIndicator(Varde varde) {
        return new VardeHealthIndicator(varde);
    }
}
