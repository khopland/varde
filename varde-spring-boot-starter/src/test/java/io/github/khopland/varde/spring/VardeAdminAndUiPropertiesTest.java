package io.github.khopland.varde.spring;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;

/** {@code varde.admin.query-timeout}, {@code varde.ui.request-timeout} and {@code varde.ui.max-concurrent-requests}. */
class VardeAdminAndUiPropertiesTest {

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties({VardeAdminProperties.class, VardeUiProperties.class})
    static class PropertiesConfig {}

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
        .withUserConfiguration(PropertiesConfig.class);

    @Test
    void defaultsMatchTheDashboard() {
        runner.run(ctx -> {
            assertThat(ctx.getBean(VardeAdminProperties.class).getQueryTimeout()).isEqualTo(Duration.ofSeconds(10));
            VardeUiProperties ui = ctx.getBean(VardeUiProperties.class);
            assertThat(ui.getRequestTimeout()).isEqualTo(Duration.ofSeconds(30));
            assertThat(ui.getMaxConcurrentRequests()).isEqualTo(8);
        });
    }

    @Test
    void bindsAndValidates() {
        runner.withPropertyValues(
            "varde.admin.query-timeout=0",
            "varde.ui.request-timeout=45s",
            "varde.ui.max-concurrent-requests=3"
        ).run(ctx -> {
            assertThat(ctx.getBean(VardeAdminProperties.class).getQueryTimeout()).isZero();
            assertThat(ctx.getBean(VardeUiProperties.class).getRequestTimeout()).isEqualTo(Duration.ofSeconds(45));
            assertThat(ctx.getBean(VardeUiProperties.class).getMaxConcurrentRequests()).isEqualTo(3);
        });
        runner.withPropertyValues("varde.admin.query-timeout=-1s").run(ctx -> assertThat(ctx).hasFailed());
        runner.withPropertyValues("varde.ui.request-timeout=0s").run(ctx -> assertThat(ctx).hasFailed());
        runner.withPropertyValues("varde.ui.max-concurrent-requests=0").run(ctx -> assertThat(ctx).hasFailed());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "varde.ui.port=70000",
        "varde.ui.port=-1",
        "varde.max-db-in-flight=0",
        "varde.max-payload-bytes=-1",
        "varde.metrics.queue-refresh-interval=0s",
        "varde.metrics.queue-refresh-interval=-1s",
        "varde.metrics.queue-query-timeout=-1s",
        "varde.metrics.queue-backoff-factor=0.5",
        "varde.metrics.queue-backoff-factor=NaN",
        "varde.metrics.queue-max-refresh-interval=0s",
        "varde.metrics.queue-max-refresh-interval=-1s"
    })
    void refusesAValueThatMakesNoSense(String property) {
        String name = property.substring(0, property.indexOf('='));
        new ApplicationContextRunner().withUserConfiguration(EveryProperty.class).withPropertyValues(property)
            .run(ctx -> assertThat(ctx).getFailure().rootCause().hasMessageContaining(name));
    }

    @EnableConfigurationProperties({VardeProperties.class, VardeUiProperties.class, VardeMetricsProperties.class})
    static class EveryProperty {}
}
