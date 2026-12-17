package io.github.khopland.varde.spring;

import io.github.khopland.varde.micrometer.ObservationVardeObserver;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Registers {@link ObservationVardeObserver} when Micrometer Observation and an
 * {@link ObservationRegistry} bean are available.
 */
@AutoConfiguration(
    before = VardeAutoConfiguration.class,
    afterName = "org.springframework.boot.micrometer.observation.autoconfigure.ObservationAutoConfiguration"
)
@ConditionalOnClass({ObservationRegistry.class, ObservationVardeObserver.class})
@ConditionalOnBean(ObservationRegistry.class)
@ConditionalOnProperty(prefix = "varde", name = "enabled", havingValue = "true", matchIfMissing = true)
public class VardeObservationAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(ObservationVardeObserver.class)
    public ObservationVardeObserver vardeObservationObserver(ObservationRegistry observationRegistry) {
        return new ObservationVardeObserver(observationRegistry);
    }
}
