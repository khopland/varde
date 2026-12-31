package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.Map;
import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.info.Info;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.mock.env.MockEnvironment;

import static org.assertj.core.api.Assertions.assertThat;

/** Regression tests for Spring Boot 4 auto-configuration conditions, DataSource ambiguity, relaxed binding, and info contributor. */
class VardeSpringHardeningTest {

    @Test
    void multipleVardeDataSourceBeansFailFastInsteadOfFallingBack() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class))
                .withUserConfiguration(TwoQualifiedDataSources.class)
                .withPropertyValues("varde.auto-start=false")
                .withBean("backingDb", DataSource.class, db::dataSource, bd -> bd.setDestroyMethodName(""))
                .run(ctx -> {
                    assertThat(ctx).hasFailed();
                    assertThat(ctx.getStartupFailure())
                        .rootCause()
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("Multiple @VardeDataSource beans");
                });
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class TwoQualifiedDataSources {
        @Bean
        @VardeDataSource
        DataSource first(DataSource backingDb) {
            return backingDb;
        }

        @Bean
        @VardeDataSource
        DataSource second(DataSource backingDb) {
            return backingDb;
        }
    }

    @Test
    void resolveTimingsHonorsRelaxedBindingEnvironmentVariablesAndCamelCase() {
        VardeProperties props = new VardeProperties();
        props.setNodeLease(Duration.ofSeconds(45));
        props.setShutdownDrainTimeout(Duration.ofSeconds(15));
        props.setHeartbeatInterval(Duration.ofSeconds(7));

        MockEnvironment env = new MockEnvironment()
            .withProperty("varde.shutdownDrainTimeout", "15s");
        env.getPropertySources().addLast(new org.springframework.core.env.SystemEnvironmentPropertySource(
            "systemEnvironment", Map.of("VARDE_NODE_LEASE", "45s", "VARDE_HEARTBEAT_INTERVAL", "7s")));

        VardeAutoConfiguration.LifecycleTimings timings =
            VardeAutoConfiguration.resolveTimings(props, env, true, false);

        assertThat(timings.devToolsApplied()).isFalse();
        assertThat(timings.nodeLease()).isEqualTo(Duration.ofSeconds(45));
        assertThat(timings.shutdownDrainTimeout()).isEqualTo(Duration.ofSeconds(15));
        assertThat(timings.heartbeatInterval()).isEqualTo(Duration.ofSeconds(7));
    }

    @Test
    void heartbeatPoolBacksOffWhenUserSuppliesCustomVardeBean() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeHeartbeatPoolAutoConfiguration.class, VardeAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource, bd -> bd.setDestroyMethodName(""))
                .withBean(Varde.class, () -> Varde.builder(db.dataSource()).producerOnly().migrateSchema(false).build())
                .withPropertyValues("varde.auto-start=false")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).doesNotHaveBean(VardeHeartbeatPool.class);
                });
        }
    }

    @Test
    void actuatorEndpointAndHealthIndicatorHonorSpringBoot4DisableProperties() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            // management.endpoint.varde.access=none disables VardeActuatorEndpoint
            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class, VardeHealthAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource, bd -> bd.setDestroyMethodName(""))
                .withPropertyValues(
                    "varde.auto-start=false",
                    "varde.dedicated-heartbeat-pool=false",
                    "management.endpoint.varde.access=none",
                    "management.health.varde.enabled=false"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).doesNotHaveBean(VardeActuatorEndpoint.class);
                    assertThat(ctx).doesNotHaveBean(VardeHealthIndicator.class);
                });

            // management.endpoints.access.default=none disables unless explicitly overridden
            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource, bd -> bd.setDestroyMethodName(""))
                .withPropertyValues(
                    "varde.auto-start=false",
                    "varde.dedicated-heartbeat-pool=false",
                    "management.endpoints.access.default=none"
                )
                .run(ctx -> assertThat(ctx).doesNotHaveBean(VardeActuatorEndpoint.class));

            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeAdminAutoConfiguration.class))
                .withBean(DataSource.class, db::dataSource, bd -> bd.setDestroyMethodName(""))
                .withPropertyValues(
                    "varde.auto-start=false",
                    "varde.dedicated-heartbeat-pool=false",
                    "management.endpoints.access.default=none",
                    "management.endpoint.varde.access=read_only"
                )
                .run(ctx -> assertThat(ctx).hasSingleBean(VardeActuatorEndpoint.class));
        }
    }

    @Test
    void infoContributorReportsRatelimitAndPipelineModules() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Varde varde = Varde.builder(db.dataSource()).producerOnly().migrateSchema(false).build()) {
            VardeInfoContributor contributor = new VardeInfoContributor(varde, new VardeProperties());
            Info.Builder builder = new Info.Builder();
            contributor.contribute(builder);
            @SuppressWarnings("unchecked")
            Map<String, Object> vardeInfo = (Map<String, Object>) builder.build().getDetails().get("varde");
            @SuppressWarnings("unchecked")
            Map<String, Boolean> modules = (Map<String, Boolean>) vardeInfo.get("modules");
            assertThat(modules).containsKeys("ui", "recurring", "ratelimit", "micrometer", "concurrency", "pipeline");
            assertThat(modules.get("ratelimit")).isTrue();
            assertThat(modules.get("pipeline")).isTrue();
        }
    }
}
