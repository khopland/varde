package io.github.khopland.varde.spring;

import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.recurring.VardeScheduler;
import io.github.khopland.varde.ui.VardeUiServer;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies all optional Spring Boot 4 auto-configurations load cleanly with zero NoClassDefFoundError
 * when HikariCP, varde-recurring, varde-ui, or Jackson 3 are absent from the classpath.
 */
class VardeClasspathOptionalityTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(
            VardeHeartbeatPoolAutoConfiguration.class,
            VardeAutoConfiguration.class,
            VardeRecurringAutoConfiguration.class,
            VardeUiAutoConfiguration.class
        ))
        .withPropertyValues("varde.auto-start=false")
        .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"));

    @Test
    void loadsCleanlyWhenHikariRecurringUiAndJacksonAreAbsent() {
        runner
            .withClassLoader(new FilteredClassLoader(
                HikariDataSource.class,
                VardeScheduler.class,
                VardeUiServer.class,
                tools.jackson.databind.json.JsonMapper.class
            ))
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(Varde.class);
                assertThat(ctx).doesNotHaveBean(VardeHeartbeatPool.class);
                assertThat(ctx).doesNotHaveBean(VardeScheduler.class);
                assertThat(ctx).doesNotHaveBean(VardeUiServer.class);
                assertThat(ctx).doesNotHaveBean(JacksonPayloadCodecs.class);
            });
    }
}
