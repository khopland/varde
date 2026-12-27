package io.github.khopland.varde.spring;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.VardeScheduler;

import org.junit.jupiter.api.Test;
import org.springframework.boot.LazyInitializationBeanFactoryPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DelegatingDataSource;

import static org.assertj.core.api.Assertions.assertThat;

/** What the start of an application makes of {@link VardeScheduled} methods and of schedules. */
class VardeMethodHandlersStartTest {

    static final TopicRef<String> JOBS = TopicRef.of("start-jobs", String.class);

    static class Handlers {
        @VardeScheduled(name = "start-tick", fixedRate = "1h")
        public void tick() {}
    }

    static class SixFields {
        @VardeScheduled(cron = "0 0 7 * * 1")
        public void weekly() {}
    }

    static class NoTime {
        @VardeScheduled(fixedRate = "0s")
        public void always() {}
    }

    static class SameName {
        @VardeScheduled(name = "start-tick", fixedRate = "2h")
        public void other() {}
    }

    @Configuration(proxyBeanMethods = false)
    static class LazyBean {
        @Bean
        @Lazy
        Handlers handlers() {
            return new Handlers();
        }
    }

    @Test
    void lazyInitializationOfTheApplicationStillFindsTheMethods() {
        run(runner -> runner.withBean(Handlers.class)
            .withInitializer(ctx -> ctx.addBeanFactoryPostProcessor(new LazyInitializationBeanFactoryPostProcessor())),
            VardeMethodHandlersStartTest::runsBothMethods);
    }

    @Test
    void aLazyBeanStillHasItsMethodsRun() {
        run(runner -> runner.withUserConfiguration(LazyBean.class), VardeMethodHandlersStartTest::runsBothMethods);
    }

    private static void runsBothMethods(AssertableApplicationContext ctx) {
        assertThat(ctx).hasNotFailed();
        assertThat(ctx.getBean(Varde.class).admin().cluster().nodes()).flatExtracting(node -> node.topics())
            .contains("scheduled.start-tick");
        assertThat(ctx.getBean(VardeScheduler.class).find("start-tick")).isPresent();
    }

    @Test
    void aCronExpressionThatCantBeReadNamesTheMethod() {
        run(runner -> runner.withBean(SixFields.class), ctx -> assertThat(ctx).getFailure()
            .hasStackTraceContaining(VardeSetupException.class.getName())
            .hasStackTraceContaining("SixFields.weekly").hasStackTraceContaining("leave out the seconds"));
    }

    @Test
    void aFixedRateOfZeroNamesTheMethod() {
        run(runner -> runner.withBean(NoTime.class), ctx -> assertThat(ctx).getFailure()
            .hasStackTraceContaining("NoTime.always"));
    }

    @Test
    void twoSchedulesOfOneNameFailTheStart() {
        run(runner -> runner.withBean(Handlers.class).withBean(SameName.class), ctx -> assertThat(ctx).getFailure()
            .hasStackTraceContaining("start-tick").hasStackTraceContaining(VardeSetupException.class.getName()));
        run(runner -> runner.withBean(Handlers.class).withBean("schedule", RecurringSchedule.class,
            () -> RecurringSchedule.fixedRate("start-tick", JOBS, "x", "x", Duration.ofHours(3))),
            ctx -> assertThat(ctx).getFailure().hasStackTraceContaining("start-tick")
                .hasStackTraceContaining(VardeSetupException.class.getName()));
    }

    @Test
    void anOverdueScheduleThatTheNewReleaseLacksDoesNotFireAnyMore() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            run(db, runner -> runner.withBean(Handlers.class), VardeMethodHandlersStartTest::runsBothMethods);
            JdbcClient jdbc = JdbcClient.create(db.dataSource());
            jdbc.sql("UPDATE varde.schedule SET next_fire_at = now() - interval '1 hour'").update();
            run(db, runner -> runner.withPropertyValues("varde.recurring.prune-unregistered=true"),
                ctx -> assertThat(ctx.getBean(VardeScheduler.class).list()).isEmpty());
            assertThat(jdbc.sql("SELECT count(*) FROM varde.task_view").query(Long.class).single()).isZero();
        }
    }

    private static void run(UnaryOperator<ApplicationContextRunner> setup, Consumer<AssertableApplicationContext> check) {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            run(db, setup, check);
        }
    }

    private static void run(EmbeddedVardePostgres.TestDatabase db, UnaryOperator<ApplicationContextRunner> setup,
                            Consumer<AssertableApplicationContext> check) {
        setup.apply(new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeRecurringAutoConfiguration.class))
                // Not the pool itself, which the first context to end would close
                .withBean(DataSource.class, () -> new DelegatingDataSource(db.dataSource()))
                .withPropertyValues("varde.dedicated-heartbeat-pool=false"))
            .run(check::accept);
    }
}
