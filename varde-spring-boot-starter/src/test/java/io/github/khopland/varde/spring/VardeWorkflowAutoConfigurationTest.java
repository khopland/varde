package io.github.khopland.varde.spring;

import java.time.Duration;

import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowHandler;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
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
            assertThat(props.resolveMigrateSchema(true)).isTrue();
            assertThat(props.getRunPruneInterval()).isEqualTo(Duration.ofHours(1));
        });
    }

    /** Named {@code farewell} by convention. */
    static class FarewellWorkflow extends GreetWorkflow {}

    @Test
    void flowConfigurersAdjustTheBuilder() {
        runner.withBean(VardeWorkflowConfigurer.class, () -> builder -> builder.handler(new FarewellWorkflow()))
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
    void bindsFlowPropertiesAndResolvesMigrateSchema() {
        runner.withPropertyValues(
            "varde.migrate-schema=false",
            "varde.workflow.run-prune-interval=15m"
        ).run(ctx -> {
            assertThat(ctx).hasNotFailed();
            VardeProperties properties = ctx.getBean(VardeProperties.class);
            VardeWorkflowProperties flow = ctx.getBean(VardeWorkflowProperties.class);
            assertThat(flow.getMigrateSchema()).isNull();
            assertThat(flow.resolveMigrateSchema(properties.isMigrateSchema())).isFalse();
            assertThat(flow.getRunPruneInterval()).isEqualTo(Duration.ofMinutes(15));
        });

        runner.withPropertyValues(
            "varde.migrate-schema=false",
            "varde.workflow.migrate-schema=true"
        ).run(ctx -> {
            assertThat(ctx).hasNotFailed();
            VardeProperties properties = ctx.getBean(VardeProperties.class);
            assertThat(ctx.getBean(VardeWorkflowProperties.class).resolveMigrateSchema(properties.isMigrateSchema())).isTrue();
        });
    }

    @Configuration
    static class WorkflowConfig {
        @Bean
        GreetWorkflow greetWorkflow() {
            return new GreetWorkflow();
        }
    }
}
