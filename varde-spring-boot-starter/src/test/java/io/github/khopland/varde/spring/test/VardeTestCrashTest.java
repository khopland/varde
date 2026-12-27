package io.github.khopland.varde.spring.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.Chaos;
import io.github.khopland.varde.junit.CrashReport;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.VardeCommitHooks;
import java.util.Objects;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/** Crash tests see what a Spring application does on a pool of its own. */
@SpringBootTest(classes = VardeTestCrashTest.App.class)
@VardeTest
class VardeTestCrashTest {

    static final TopicRef<String> RIGHT = TopicRef.of("vt-crash-right", String.class);
    static final TopicRef<String> WRONG = TopicRef.of("vt-crash-wrong", String.class);

    record RightHandler() implements TopicHandler<String> {
        @Override
        public TopicRef<String> topic() {
            return RIGHT;
        }

        @Override
        public Decision handle(Task<String> task) {
            task.onCommit(VardeCommitHooks.jdbcTemplate(jdbc ->
                jdbc.update("INSERT INTO crash_payment (key) VALUES (?)", task.identifier())));
            return Decision.success();
        }
    }

    record WrongHandler(JdbcTemplate jdbc, TransactionTemplate transaction) implements TopicHandler<String> {
        @Override
        public TopicRef<String> topic() {
            return WRONG;
        }

        @Override
        public Decision handle(Task<String> task) {
            transaction.executeWithoutResult(_ ->
                jdbc.update("INSERT INTO crash_payment (key) VALUES (?)", task.identifier()));
            return Decision.success();
        }
    }

    @Autowired Varde varde;
    @Autowired VardeTester tester;
    @Autowired JdbcTemplate jdbc;
    @Autowired HikariDataSource pool;

    @BeforeEach
    void createTable() {
        jdbc.execute("CREATE TABLE IF NOT EXISTS crash_payment (key text NOT NULL)");
    }

    private int payments(String key) {
        return Objects.requireNonNull(jdbc.queryForObject("SELECT count(*) FROM crash_payment WHERE key = ?", Integer.class, key));
    }

    @Test
    void seesCommitHooksThatUseSpring() {
        assertThat(pool.getMaximumPoolSize()).isEqualTo(12);

        CrashReport report = tester.assertSurvivesEveryCrash(run -> TaskDraft.of(RIGHT, "right-" + run, "x"),
            run -> assertThat(payments("right-" + run)).isEqualTo(1));

        assertThat(report.points()).extracting(CrashReport.Point::place).containsExactly(
            "before INSERT INTO crash_payment (key) VALUES (?)", "after INSERT INTO crash_payment (key) VALUES (?)",
            "before the commit of the task");
        assertThat(report.points().getFirst().code()).startsWith("VardeTestCrashTest.RightHandler.handle(VardeTestCrashTest.java:");
    }

    @Test
    void findsATransactionOfItsOwn() {
        assertThatThrownBy(() -> tester.assertSurvivesEveryCrash(run -> TaskDraft.of(WRONG, "wrong-" + run, "x"),
            run -> assertThat(payments("wrong-" + run)).isEqualTo(1)))
            .hasMessageContainingAll("does not survive 2 of 5 crashes", "point 4, after a commit, at VardeTestCrashTest.WrongHandler.handle(");
    }

    @Test
    void chaosReachesSpringTransactions() {
        assertThat(tester.withChaos(Chaos.seeded(3).nothing().jdbcErrors(1), () -> {
            varde.push(WRONG, "chaos", "x");
            tester.drain(WRONG);
            assertThat(payments("chaos")).isEqualTo(1);
        }).injected()).hasSize(2);
    }

    @Test
    void theProxyCanBeTurnedOff() {
        assertThat(AopUtils.isAopProxy(pool)).isTrue();

        new ApplicationContextRunner().withAllowBeanDefinitionOverriding(true).withUserConfiguration(App.class)
            .withConfiguration(AutoConfigurations.of(VardeTestAutoConfiguration.class))
            .withPropertyValues("varde.test.observe-data-source=false")
            .run(context -> assertThat(AopUtils.isAopProxy(context.getBean(HikariDataSource.class))).isFalse());
    }

    @SpringBootApplication
    static class App {

        @Bean(destroyMethod = "close")
        EmbeddedVardePostgres.TestDatabase database() {
            return EmbeddedVardePostgres.createDatabase();
        }

        /** A pool that the kit knows nothing of, as one for Testcontainers would be. */
        @Bean
        DataSource dataSource(EmbeddedVardePostgres.TestDatabase database) {
            HikariConfig config = new HikariConfig();
            config.setJdbcUrl(database.dataSource().getJdbcUrl());
            config.setUsername("postgres");
            config.setMaximumPoolSize(12);
            return new HikariDataSource(config);
        }

        @Bean
        RightHandler rightHandler() {
            return new RightHandler();
        }

        @Bean
        WrongHandler wrongHandler(JdbcTemplate jdbc, TransactionTemplate transaction) {
            return new WrongHandler(jdbc, transaction);
        }
    }
}
