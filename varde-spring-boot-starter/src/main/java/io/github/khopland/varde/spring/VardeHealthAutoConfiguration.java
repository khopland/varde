package io.github.khopland.varde.spring;

import io.github.khopland.varde.Varde;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.context.annotation.Bean;

/**
 * Registers the Actuator health indicators: {@link VardeHealthIndicator} for the engine, and
 *
 * <p>The nested classes carry no {@code @Configuration}, so component scanning of this package never picks them up
 * ahead of the auto-configurations whose beans they need.
 */
@AutoConfiguration(after = VardeAutoConfiguration.class)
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
}
