package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import javax.sql.DataSource;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.workflow.KeyUniqueness;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowOptions;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.context.runner.ContextConsumer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeWorkflowAutoConfigurationTest {

    /** Named {@code greet} by convention: the {@code Workflow} suffix is stripped. */
    static class GreetWorkflow implements WorkflowHandler<String, String> {
        @Override
        public Workflow<String, String> workflow(Workflow.Builder<String, String> steps) {
            return steps.returns((run, _) -> "hello " + run.input());
        }
    }

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(
            VardeWorkflowAutoConfiguration.class,
            VardeAutoConfiguration.class
        ))
        .withPropertyValues("varde.auto-start=false")
        .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"))
        .withUserConfiguration(WorkflowConfig.class);

    @Test
    void registersWorkflowBeansAndWiresVardeWorkflowsConfigurer() {
        runner.run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx).hasSingleBean(VardeWorkflows.class);
            assertThat(ctx).hasBean("vardeWorkflowsConfigurer");
            assertThat(ctx).hasSingleBean(Varde.class);
            // Already registered from the GreetWorkflow bean, so a second registration is a duplicate
            assertThatThrownBy(() -> ctx.getBean(VardeWorkflows.class).register(new GreetWorkflow()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("greet");

            VardeWorkflowProperties props = ctx.getBean(VardeWorkflowProperties.class);
            assertThat(props.isEnabled()).isTrue();
            assertThat(props.getRunPruneInterval()).isEqualTo(Duration.ofHours(1));
        });
    }

    /** Named {@code farewell} by convention. */
    static class FarewellWorkflow extends GreetWorkflow {}

    @Test
    void flowConfigurersAdjustTheBuilder() {
        runner.withBean(VardeWorkflowConfigurer.class, () -> builder -> builder.handlers(new FarewellWorkflow()))
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThatThrownBy(() -> ctx.getBean(VardeWorkflows.class).register(new FarewellWorkflow()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("farewell");
            });
    }

    @Test
    void backsOffWhenDisabled() {
        runner.withPropertyValues("varde.workflow.enabled=false").run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx).doesNotHaveBean(VardeWorkflows.class);
            assertThat(ctx).doesNotHaveBean("vardeWorkflowsConfigurer");
        });
    }

    @Test
    void bindsWorkflowProperties() {
        runner.withPropertyValues("varde.workflow.run-prune-interval=15m").run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx.getBean(VardeWorkflowProperties.class).getRunPruneInterval()).isEqualTo(Duration.ofMinutes(15));
        });
    }

    /** What the options of {@code greet} end up as. */
    private static ContextConsumer<AssertableApplicationContext> options(
        AtomicReference<WorkflowOptions> seen, Consumer<WorkflowOptions> check
    ) {
        return ctx -> {
            assertThat(ctx).hasNotFailed();
            check.accept(seen.get());
        };
    }

    @Test
    void everyWorkflowPropertyReachesItsWorkflow() {
        AtomicReference<WorkflowOptions> seen = new AtomicReference<>();
        ApplicationContextRunner greet = runner.withBean(VardeWorkflowConfigurer.class, () -> workflows ->
            workflows.overrideWorkflowOptions("greet", options -> seen.set(options.build())));
        greet.withPropertyValues(
            "varde.workflow.defaults.concurrency=3",
            "varde.workflow.defaults.batch-size=99",
            "varde.workflow.workflows.greet.batch-size=4",
            "varde.workflow.workflows.greet.step-concurrency=5",
            "varde.workflow.workflows.greet.activation-deadline=6m",
            "varde.workflow.workflows.greet.retention=7d",
            "varde.workflow.workflows.greet.version=8",
            "varde.workflow.workflows.greet.key-uniqueness=while-open",
            "varde.workflow.workflows.greet.retry.max-attempts=9"
        ).run(options(seen, options -> assertThat(options).isEqualTo(new WorkflowOptions(
            3, 4, 5, KeyUniqueness.WHILE_OPEN, Duration.ofDays(7), 8, Duration.ofMinutes(6), RetryPolicy.standard().attempts(9)))));

        greet.withPropertyValues("varde.workflow.workflows.greet.key-uniqueness=FOREVER")
            .run(options(seen, options -> assertThat(options.keyUniqueness()).isEqualTo(KeyUniqueness.FOREVER)));
        greet.withPropertyValues(
            "varde.workflow.workflows.greet.key-uniqueness=for-duration",
            "varde.workflow.workflows.greet.key-uniqueness-duration=2h"
        ).run(options(seen, options ->
            assertThat(options.keyUniqueness()).isEqualTo(KeyUniqueness.forDuration(Duration.ofHours(2)))));
    }

    @Test
    void refusesAKeyUniquenessThatItCannotFollow() {
        runner.withPropertyValues("varde.workflow.workflows.greet.key-uniqueness=for-duration")
            .run(ctx -> assertThat(ctx).getFailure().hasStackTraceContaining("key-uniqueness-duration"));
        runner.withPropertyValues("varde.workflow.workflows.greet.key-uniqueness=sometimes")
            .run(ctx -> assertThat(ctx).getFailure().hasStackTraceContaining("sometimes"));
    }

    @Configuration
    static class WorkflowConfig {
        @Bean
        GreetWorkflow greetWorkflow() {
            return new GreetWorkflow();
        }
    }
}
