package io.github.khopland.varde.quarkus.runtime;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.quarkus.VardeWorkflowConfigurer;
import io.github.khopland.varde.workflow.KeyUniqueness;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowHandlers;
import io.github.khopland.varde.workflow.WorkflowObserver;
import io.github.khopland.varde.workflow.WorkflowOptions;

import io.quarkus.arc.All;
import io.quarkus.arc.Unremovable;
import jakarta.annotation.Priority;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.Reserve;
import jakarta.inject.Singleton;

/** Runs the {@link WorkflowHandler} beans and the {@code @VardeWorkflow} methods. */
@Singleton
public final class WorkflowModule implements VardeModule {
    private final VardeWorkflows workflows;
    private final WorkflowMethods methods;
    private final Instance<WorkflowHandler<?, ?>> handlers;
    private final Instance<WorkflowHandlers> groups;

    WorkflowModule(VardeWorkflows workflows, WorkflowMethods methods, @Any Instance<WorkflowHandler<?, ?>> handlers,
                   @Any Instance<WorkflowHandlers> groups) {
        this.workflows = workflows;
        this.methods = methods;
        this.handlers = handlers;
        this.groups = groups;
    }

    /** Makes the workflows. */
    @Singleton
    public static final class Producer {
        @Produces
        @Singleton
        @Reserve
        @Priority(0)
        @Unremovable
        VardeWorkflows workflows(VardeConfig config, @All List<WorkflowObserver> beans, @All List<ObserverSource<WorkflowObserver>> more,
                                 @All List<VardeWorkflowConfigurer> configurers) {
            VardeWorkflows.Builder builder = VardeWorkflows.builder()
                .runPruneInterval(config.workflow().runPruneInterval())
                .observer(new RequestScopes())
                .defaultWorkflowOptions(options -> apply(config.workflow().defaults(), options));
            List<WorkflowObserver> observers = new ArrayList<>(beans);
            more.forEach(source -> source.addTo(observers));
            observers.forEach(builder::observer);
            config.workflow().workflows().forEach((name, from) ->
                builder.overrideWorkflowOptions(name, options -> apply(from, options)));
            configurers.forEach(configurer -> configurer.configure(builder));
            return builder.build();
        }
    }

    /** Steps can run on threads of their own, so each has a request context. */
    private static final class RequestScopes implements WorkflowObserver {
        @Override
        public Scope openStepScope(String workflow, UUID runId, String stepName) {
            return new RequestScope.Active()::close;
        }
    }

    private static void apply(VardeConfig.WorkflowOverride from, WorkflowOptions.Builder to) {
        from.concurrency().ifPresent(to::concurrency);
        from.batchSize().ifPresent(to::batchSize);
        from.stepConcurrency().ifPresent(to::stepConcurrency);
        from.activationDeadline().ifPresent(to::activationDeadline);
        from.retention().ifPresent(to::retention);
        from.version().ifPresent(to::version);
        from.keyUniqueness().ifPresent(use -> to.keyUniqueness(switch (use) {
            case FOREVER -> KeyUniqueness.FOREVER;
            case WHILE_OPEN -> KeyUniqueness.WHILE_OPEN;
            case FOR_DURATION -> KeyUniqueness.forDuration(from.keyUniquenessDuration().orElseThrow(() ->
                new IllegalArgumentException("key-uniqueness=for-duration needs a key-uniqueness-duration")));
        }));
        if (Overrides.isSet(from.retry())) {
            to.retryPolicy(Overrides.apply(from.retry(), to.retryPolicy()));
        }
    }

    @Override
    public void configure(Varde.Builder builder) {
        workflows.accept(builder);
    }

    @Override
    public void register() {
        methods.registerOn(workflows);
        handlers.forEach(workflows::register);
        groups.forEach(group -> group.handlers().forEach(workflows::register));
    }
}
