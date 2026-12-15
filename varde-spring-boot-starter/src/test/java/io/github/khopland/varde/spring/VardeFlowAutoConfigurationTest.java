package io.github.khopland.varde.spring;

import java.time.Duration;

import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.flow.WorkflowRef;
import io.github.khopland.varde.flow.WorkflowRegistration;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.assertj.core.api.Assertions.assertThat;

class VardeFlowAutoConfigurationTest {

    static final WorkflowRef<String, String> GREET = WorkflowRef.of("greet", String.class, String.class);

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(
            VardeFlowAutoConfiguration.class,
            VardeAutoConfiguration.class
        ))
        .withPropertyValues("varde.auto-start=false")
        .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"))
        .withUserConfiguration(WorkflowConfig.class);

    @Test
    void registersWorkflowBeansAndWiresVardeFlowsConfigurer() {
        runner.run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx).hasSingleBean(VardeFlows.class);
            assertThat(ctx).hasBean("vardeFlowsConfigurer");
            assertThat(ctx).hasSingleBean(Varde.class);

            VardeProperties.Flow props = ctx.getBean(VardeProperties.class).getFlow();
            assertThat(props.isEnabled()).isTrue();
            assertThat(props.resolveMigrateSchema(true)).isTrue();
            assertThat(props.getOrphanedCheckpointRetention()).isEqualTo(Duration.ofDays(7));
            assertThat(props.getCheckpointPruneInterval()).isEqualTo(Duration.ofHours(1));
            assertThat(props.getRunPruneInterval()).isEqualTo(Duration.ofHours(1));
        });
    }

    @Test
    void backsOffWhenDisabled() {
        runner.withPropertyValues("varde.flow.enabled=false").run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx).doesNotHaveBean(VardeFlows.class);
            assertThat(ctx).doesNotHaveBean("vardeFlowsConfigurer");
        });
    }

    @Test
    void bindsFlowPropertiesAndResolvesMigrateSchema() {
        runner.withPropertyValues(
            "varde.migrate-schema=false",
            "varde.flow.orphaned-checkpoint-retention=3d",
            "varde.flow.checkpoint-prune-interval=30m",
            "varde.flow.run-prune-interval=15m"
        ).run(ctx -> {
            assertThat(ctx).hasNotFailed();
            VardeProperties properties = ctx.getBean(VardeProperties.class);
            VardeProperties.Flow flow = properties.getFlow();
            assertThat(flow.getMigrateSchema()).isNull();
            assertThat(flow.resolveMigrateSchema(properties.isMigrateSchema())).isFalse();
            assertThat(flow.getOrphanedCheckpointRetention()).isEqualTo(Duration.ofDays(3));
            assertThat(flow.getCheckpointPruneInterval()).isEqualTo(Duration.ofMinutes(30));
            assertThat(flow.getRunPruneInterval()).isEqualTo(Duration.ofMinutes(15));
        });

        runner.withPropertyValues(
            "varde.migrate-schema=false",
            "varde.flow.migrate-schema=true"
        ).run(ctx -> {
            assertThat(ctx).hasNotFailed();
            VardeProperties properties = ctx.getBean(VardeProperties.class);
            assertThat(properties.getFlow().resolveMigrateSchema(properties.isMigrateSchema())).isTrue();
        });
    }

    @Configuration
    static class WorkflowConfig {
        @Bean
        WorkflowRegistration<String, String> greetWorkflow() {
            return WorkflowRegistration.of(GREET, (flow, name) -> "hello " + name);
        }
    }
}
