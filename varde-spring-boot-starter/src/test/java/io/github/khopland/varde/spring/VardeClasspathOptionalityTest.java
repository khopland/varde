package io.github.khopland.varde.spring;

import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.crypto.VardeCrypto;
import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeTestClock;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.micrometer.MicrometerVardeObserver;
import io.github.khopland.varde.micrometer.ObservationVardeObserver;
import io.github.khopland.varde.micrometer.VardeQueueMetrics;
import io.github.khopland.varde.recurring.VardeScheduler;
import io.github.khopland.varde.spring.test.VardeTestAutoConfiguration;
import io.github.khopland.varde.spring.test.VardeTestEmbeddedPostgresAutoConfiguration;
import io.github.khopland.varde.ui.VardeUiServer;

import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies all optional Spring Boot 4 auto-configurations load cleanly with zero NoClassDefFoundError
 * when HikariCP, Micrometer, varde-recurring, varde-ui, varde-crypto, or Jackson 3 are absent from the classpath.
 */
class VardeClasspathOptionalityTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(
            VardeHeartbeatPoolAutoConfiguration.class,
            VardeMicrometerAutoConfiguration.class,
            VardeObservationAutoConfiguration.class,
            VardeFlowAutoConfiguration.class,
            VardeAutoConfiguration.class,
            VardeQueueMetricsAutoConfiguration.class,
            VardeRecurringAutoConfiguration.class,
            VardeUiAutoConfiguration.class,
            VardeCryptoAutoConfiguration.class
        ))
        // KEKs set so the crypto auto-configuration would create beans if its classes were present
        .withPropertyValues("varde.auto-start=false", "varde.crypto.keks.k1=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
        .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"));

    @Test
    void loadsCleanlyWhenOptionalDependenciesAreAbsent() {
        runner
            .withClassLoader(new FilteredClassLoader(
                HikariDataSource.class,
                MeterRegistry.class,
                ObservationRegistry.class,
                VardeScheduler.class,
                VardeUiServer.class,
                VardeCrypto.class,
                VardeFlows.class,
                tools.jackson.databind.json.JsonMapper.class
            ))
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(Varde.class);
                assertThat(ctx).doesNotHaveBean(VardeHeartbeatPool.class);
                assertThat(ctx).doesNotHaveBean(MicrometerVardeObserver.class);
                assertThat(ctx).doesNotHaveBean(ObservationVardeObserver.class);
                assertThat(ctx).doesNotHaveBean(VardeQueueMetrics.class);
                assertThat(ctx).doesNotHaveBean(VardeScheduler.class);
                assertThat(ctx).doesNotHaveBean(VardeUiServer.class);
                assertThat(ctx).doesNotHaveBean(JacksonPayloadCodecs.class);
                assertThat(ctx).doesNotHaveBean(VardeCryptoProperties.class);
                assertThat(ctx).doesNotHaveBean(VardeFlows.class);
            });
    }

    private final ApplicationContextRunner testSupportRunner = runner
        .withConfiguration(AutoConfigurations.of(
            VardeTestEmbeddedPostgresAutoConfiguration.class,
            VardeTestAutoConfiguration.class
        ))
        .withPropertyValues("varde.test.embedded-postgres=true");

    @Test
    void testSupportBacksOffWhenVardeJunitIsAbsent() {
        testSupportRunner
            .withClassLoader(new FilteredClassLoader(VardeTester.class, EmbeddedVardePostgres.class, VardeCrypto.class))
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(Varde.class);
                assertThat(ctx).doesNotHaveBean(VardeTestClock.class);
                assertThat(ctx).doesNotHaveBean(EmbeddedVardePostgres.TestDatabase.class);
            });
    }

    @Test
    void testSupportLoadsWithoutVardeRecurringAndKeepsAnExistingDataSource() {
        testSupportRunner
            .withClassLoader(new FilteredClassLoader(VardeScheduler.class, VardeCrypto.class))
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(VardeTester.class);
                assertThat(ctx).hasSingleBean(VardeTestClock.class);
                assertThat(ctx).doesNotHaveBean(VardeScheduler.class);
                // The DataSource supplied by the runner wins over the embedded one
                assertThat(ctx).hasSingleBean(DataSource.class);
                assertThat(ctx).doesNotHaveBean(EmbeddedVardePostgres.TestDatabase.class);
            });
    }

    @Test
    void uiServerBootsWithoutVardeFlow() {
        runner
            .withPropertyValues("varde.ui.enabled=true", "varde.ui.port=0")
            .withClassLoader(new FilteredClassLoader(VardeFlows.class, VardeCrypto.class))
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(VardeUiServer.class);
                assertThat(ctx).doesNotHaveBean(VardeFlows.class);
                assertThat(ctx).doesNotHaveBean("vardeUiFlowsCustomizer");
            });
    }

    @Test
    void testSupportLoadsWithoutVardeFlowFeedOrCrypto() {
        testSupportRunner
            .withClassLoader(new FilteredClassLoader(
                VardeFlows.class, io.github.khopland.varde.feed.VardeFeeds.class, VardeCrypto.class))
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(VardeTester.class);
                assertThat(ctx).doesNotHaveBean(io.github.khopland.varde.flow.FlowTester.class);
                assertThat(ctx).doesNotHaveBean("vardeFlowsTestHook");
                assertThat(ctx).doesNotHaveBean("vardeFeedsTestHook");
                assertThat(ctx).doesNotHaveBean("vardeCryptoTestHook");
            });
    }
}
