package io.github.khopland.varde.spring;

import io.github.khopland.varde.opentelemetry.OpenTelemetryVardeObserver;

import io.opentelemetry.api.OpenTelemetry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

/** The starter traces with {@code varde-opentelemetry} when the application has an {@link OpenTelemetry} bean. */
class VardeOpenTelemetryAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(VardeObservabilityAutoConfiguration.class));

    @Test
    void anOpenTelemetryBeanGetsAnObserver() {
        runner.withBean(OpenTelemetry.class, OpenTelemetry::noop)
            .run(ctx -> assertThat(ctx).hasSingleBean(OpenTelemetryVardeObserver.class));
    }

    @Test
    void noOpenTelemetryBeanNoObserver() {
        runner.run(ctx -> assertThat(ctx).doesNotHaveBean(OpenTelemetryVardeObserver.class));
    }

    @Test
    void aPropertyTurnsItOff() {
        runner.withBean(OpenTelemetry.class, OpenTelemetry::noop)
            .withPropertyValues("varde.opentelemetry.enabled=false")
            .run(ctx -> assertThat(ctx).doesNotHaveBean(OpenTelemetryVardeObserver.class));
    }
}
