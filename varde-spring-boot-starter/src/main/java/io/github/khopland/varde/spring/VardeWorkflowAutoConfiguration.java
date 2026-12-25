package io.github.khopland.varde.spring;

import java.util.Locale;
import java.util.function.Consumer;
import javax.sql.DataSource;

import io.github.khopland.varde.workflow.KeyUniqueness;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowHandlers;
import io.github.khopland.varde.workflow.WorkflowObserver;
import io.github.khopland.varde.workflow.WorkflowOptions;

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
 * Auto-configures {@link VardeWorkflows} when {@code varde-workflow} is on the classpath, registering all
 * {@link WorkflowHandler} beans and {@link VardeWorkflow} methods after singleton creation (avoiding circular DI) and wiring
 * workflow lifecycle and YAML overrides onto {@code Varde.Builder}.
 */
@AutoConfiguration(
    before = VardeAutoConfiguration.class,
    afterName = "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration"
)
@ConditionalOnClass(VardeWorkflows.class)
@ConditionalOnBean(DataSource.class)
@ConditionalOnProperty(name = {"varde.enabled", "varde.workflow.enabled"}, havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties({VardeProperties.class, VardeWorkflowProperties.class})
public class VardeWorkflowAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public VardeWorkflows vardeWorkflows(VardeWorkflowProperties cfg,
                                 ObjectProvider<WorkflowObserver> observers,
                                 ObjectProvider<VardeWorkflowConfigurer> configurers,
                                 ObjectProvider<Consumer<VardeWorkflows.Builder>> customizers) {
        VardeWorkflows.Builder builder = VardeWorkflows.builder()
            .runPruneInterval(cfg.getRunPruneInterval());
        observers.orderedStream().forEach(builder::observer);
        builder.defaultWorkflowOptions(opts -> applyOverride(cfg.getDefaults(), opts));
        cfg.getWorkflows().forEach((name, override) ->
            builder.overrideWorkflowOptions(name, opts -> applyOverride(override, opts)));
        configurers.orderedStream().forEach(configurer -> configurer.configure(builder));
        customizers.orderedStream().forEach(customizer -> customizer.accept(builder));
        return builder.build();
    }

    /** Finds {@link VardeWorkflow} methods. */
    @Bean
    static VardeWorkflowMethods vardeWorkflowMethods() {
        return new VardeWorkflowMethods();
    }

    @Bean
    public SmartInitializingSingleton vardeWorkflowHandlerRegistrar(
        VardeWorkflows flows,
        VardeWorkflowMethods methods,
        ObjectProvider<WorkflowHandler<?, ?>> workflowHandlers,
        ObjectProvider<WorkflowHandlers> groupedWorkflowHandlers
    ) {
        return () -> {
            methods.registerOn(flows);
            workflowHandlers.orderedStream().forEach(flows::register);
            groupedWorkflowHandlers.orderedStream().flatMap(group -> group.handlers().stream()).forEach(flows::register);
        };
    }

    @Bean
    public VardeConfigurer vardeWorkflowsConfigurer(VardeWorkflows flows) {
        return flows::accept;
    }

    private static void applyOverride(VardeWorkflowProperties.WorkflowOverride override, WorkflowOptions.Builder b) {
        if (override.getConcurrency() != null) {
            b.concurrency(override.getConcurrency());
        }
        if (override.getBatchSize() != null) {
            b.batchSize(override.getBatchSize());
        }
        if (override.getStepConcurrency() != null) {
            b.stepConcurrency(override.getStepConcurrency());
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
