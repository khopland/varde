package io.github.khopland.varde.spring;

import java.util.function.Consumer;

import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.flow.WorkflowRegistration;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configures {@link VardeFlows} when {@code varde-flow} is on the classpath, collecting every
 * {@link WorkflowRegistration} bean and registering its driver topics and lifecycle on {@code Varde.Builder}.
 */
@AutoConfiguration(before = VardeAutoConfiguration.class)
@ConditionalOnClass(VardeFlows.class)
@ConditionalOnProperty(prefix = "varde.flow", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(VardeProperties.class)
public class VardeFlowAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public VardeFlows vardeFlows(VardeProperties properties,
                                 ObjectProvider<WorkflowRegistration<?, ?>> registrations,
                                 ObjectProvider<Consumer<VardeFlows.Builder>> customizers) {
        VardeProperties.Flow cfg = properties.getFlow();
        VardeFlows.Builder builder = VardeFlows.builder()
            .migrateSchema(cfg.resolveMigrateSchema(properties.isMigrateSchema()))
            .orphanedCheckpointRetention(cfg.getOrphanedCheckpointRetention())
            .checkpointPruneInterval(cfg.getCheckpointPruneInterval())
            .runPruneInterval(cfg.getRunPruneInterval());
        registrations.orderedStream().forEach(builder::registration);
        customizers.orderedStream().forEach(customizer -> customizer.accept(builder));
        return builder.build();
    }

    @Bean
    public VardeConfigurer vardeFlowsConfigurer(VardeFlows flows) {
        return flows::configure;
    }
}
