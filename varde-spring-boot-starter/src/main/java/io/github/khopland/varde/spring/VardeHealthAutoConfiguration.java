package io.github.khopland.varde.spring;

import io.github.khopland.varde.Varde;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.health.autoconfigure.contributor.ConditionalOnEnabledHealthIndicator;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.context.annotation.Bean;

/**
 * Registers the Actuator health indicator, {@link VardeHealthIndicator}.
 *
 * <p>The nested class carries no {@code @Configuration}, so component scanning of this package never picks it up
 * ahead of the auto-configuration whose bean it needs.
 */
@AutoConfiguration(after = VardeAutoConfiguration.class)
@ConditionalOnClass(AbstractHealthIndicator.class)
@ConditionalOnEnabledHealthIndicator("varde")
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
