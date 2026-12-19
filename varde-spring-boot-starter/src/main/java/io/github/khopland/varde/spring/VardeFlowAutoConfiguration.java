package io.github.khopland.varde.spring;

import java.util.Locale;
import java.util.function.Consumer;
import javax.sql.DataSource;

import io.github.khopland.varde.flow.FlowObserver;
import io.github.khopland.varde.flow.KeyUniqueness;
import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.flow.WorkflowHandler;
import io.github.khopland.varde.flow.WorkflowOptions;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configures {@link VardeFlows} when {@code varde-flow} is on the classpath, registering all
 * {@link WorkflowHandler} beans after singleton creation (avoiding circular DI) and wiring
 * workflow lifecycle and YAML overrides onto {@code Varde.Builder}.
 */
@AutoConfiguration(
    before = VardeAutoConfiguration.class,
    afterName = "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration"
)
@ConditionalOnClass(VardeFlows.class)
@ConditionalOnBean(DataSource.class)
@ConditionalOnProperty(name = {"varde.enabled", "varde.flow.enabled"}, havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties({VardeProperties.class, VardeFlowProperties.class})
public class VardeFlowAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public VardeFlows vardeFlows(VardeProperties properties, VardeFlowProperties cfg,
                                 ObjectProvider<FlowObserver> observers,
                                 ObjectProvider<VardeFlowConfigurer> configurers,
                                 ObjectProvider<Consumer<VardeFlows.Builder>> customizers) {
        VardeFlows.Builder builder = VardeFlows.builder()
            .migrateSchema(cfg.resolveMigrateSchema(properties.isMigrateSchema()))
            .runPruneInterval(cfg.getRunPruneInterval());
        observers.orderedStream().forEach(builder::observer);
        builder.defaultWorkflowOptions(opts -> applyOverride(cfg.getDefaults(), opts));
        cfg.getWorkflows().forEach((name, override) ->
            builder.overrideWorkflowOptions(name, opts -> applyOverride(override, opts)));
        configurers.orderedStream().forEach(configurer -> configurer.configure(builder));
        customizers.orderedStream().forEach(customizer -> customizer.accept(builder));
        return builder.build();
    }

    @Bean
    public SmartInitializingSingleton vardeWorkflowHandlerRegistrar(
        VardeFlows flows,
        ObjectProvider<WorkflowHandler<?, ?>> workflowHandlers
    ) {
        return () -> workflowHandlers.orderedStream().forEach(flows::register);
    }

    @Bean
    public VardeConfigurer vardeFlowsConfigurer(VardeFlows flows) {
        return flows::configure;
    }

    private static void applyOverride(VardeFlowProperties.WorkflowOverride override, WorkflowOptions.Builder b) {
        if (override.getConcurrency() != null) {
            b.concurrency(override.getConcurrency());
        }
        if (override.getActivationDeadline() != null) {
            b.activationDeadline(override.getActivationDeadline());
        }
        if (override.getRetention() != null) {
            b.retention(override.getRetention());
        }
        if (override.getVersion() != null) {
            b.version(override.getVersion());
        }
        if (override.getKeyUniqueness() != null && !override.getKeyUniqueness().isBlank()) {
            String mode = override.getKeyUniqueness().trim().toUpperCase(Locale.ROOT).replace('-', '_');
            switch (mode) {
                case "FOREVER" -> b.keyUniqueness(KeyUniqueness.FOREVER);
                case "WHILE_OPEN" -> b.keyUniqueness(KeyUniqueness.WHILE_OPEN);
                case "FOR_DURATION" -> {
                    if (override.getKeyUniquenessDuration() == null) {
                        throw new IllegalArgumentException(
                            "key-uniqueness-duration is required when key-uniqueness is FOR_DURATION");
                    }
                    b.keyUniqueness(KeyUniqueness.forDuration(override.getKeyUniquenessDuration()));
                }
                default -> throw new IllegalArgumentException("Unknown workflow key-uniqueness: " + override.getKeyUniqueness());
            }
        }
        if (override.getRetry().hasAnyOverride()) {
            b.retryPolicy(override.getRetry().applyTo(b.retryPolicy()));
        }
    }
}
