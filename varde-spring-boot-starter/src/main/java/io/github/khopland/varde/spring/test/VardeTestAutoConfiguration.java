package io.github.khopland.varde.spring.test;

import java.time.Duration;
import java.util.List;

import io.github.khopland.varde.Retention;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.junit.VardeTestClock;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.recurring.VardeScheduler;
import io.github.khopland.varde.spring.VardeAutoConfiguration;
import io.github.khopland.varde.spring.VardeConfigurer;
import io.github.khopland.varde.spring.VardeFeedAutoConfiguration;
import io.github.khopland.varde.spring.VardeRecurringAutoConfiguration;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;

/**
 * Test auto-configuration imported by {@link VardeTest}: a movable {@link VardeTestClock} wired into
 * the auto-configured {@link Varde} (and {@link VardeScheduler}), plus a {@link VardeTester} bean.
 * {@link VardeTester#reset()} also resets the companion modules that are present: feed state and published feed events.
 */
@AutoConfiguration(after = {
    VardeAutoConfiguration.class,
    VardeRecurringAutoConfiguration.class,
    VardeFeedAutoConfiguration.class
})
@ConditionalOnClass(VardeTester.class)
@ConditionalOnBean(Varde.class)
public class VardeTestAutoConfiguration {

    /** Turn it off with {@code varde.test.observe-data-source=false} if something needs the bean itself. */
    @Bean
    @ConditionalOnProperty(name = "varde.test.observe-data-source", havingValue = "true", matchIfMissing = true)
    static VardeTestDataSources vardeTestDataSources() {
        return new VardeTestDataSources();
    }

    @Bean
    @ConditionalOnMissingBean
    VardeTestClock vardeTestClock() {
        return new VardeTestClock();
    }

    @Bean
    @Order(Ordered.HIGHEST_PRECEDENCE)
    VardeConfigurer vardeTestClockConfigurer(VardeTestClock clock) {
        return builder -> builder
            .clockOffsetSupplier(clock)
            .defaultRetention(Retention.allOutcomes(Duration.ofDays(7)));
    }

    @Bean
    @ConditionalOnMissingBean
    VardeTester vardeTester(
        Varde varde,
        VardeTestClock clock,
        ObjectProvider<VardeTestHook> hookProvider,
        Environment environment
    ) {
        clock.attach(varde);
        List<VardeTestHook> hooks = hookProvider.orderedStream().toList();
        VardeTester tester = VardeTester.of(
            List.of(varde),
            (Duration delta) -> {
                clock.advance(delta);
                hooks.forEach(VardeTestHook::afterClockMove);
            },
            clock::reset
        );
        hooks.forEach(hook -> tester.addResetHook(hook::onReset));
        hooks.forEach(hook -> tester.addAfterResetHook(hook::afterReset));
        // Created before VardeLifecycle starts the engine, so no worker claims anything unasked
        VardeTest.Processing processing = environment.getProperty(
            VardeTestContextCustomizerFactory.PROCESSING_PROPERTY, VardeTest.Processing.class, VardeTest.Processing.AUTO);
        if (processing == VardeTest.Processing.MANUAL) {
            tester.setManualProcessing(true);
        }
        return tester;
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(VardeScheduler.class)
    static class RecurringTestConfiguration {

        @Bean
        VardeTestHook vardeSchedulerTestHook(ObjectProvider<VardeScheduler> scheduler) {
            return new VardeTestHook() {
                @Override
                public void afterClockMove() {
                    VardeScheduler s = scheduler.getIfAvailable();
                    if (s != null && s.isRunning()) {
                        while (s.fireDueOnce() >= 50) {
                            // keep firing until every due schedule has enqueued its task
                        }
                        s.wake();
                    }
                }

                @Override
                public void onReset() {
                    VardeScheduler s = scheduler.getIfAvailable();
                    if (s != null && s.isRunning()) {
                        s.resetScheduleState();
                    }
                }
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(VardeFeeds.class)
    static class FeedTestConfiguration {

        /** After the tasks are wiped, so the first polls it seeds survive the reset. */
        @Bean
        VardeTestHook vardeFeedsTestHook(ObjectProvider<VardeFeeds> feeds) {
            return new VardeTestHook() {
                @Override
                public void afterReset() {
                    VardeFeeds f = feeds.getIfAvailable();
                    if (f != null && f.isRunning()) {
                        f.resetForTests();
                    }
                }
            };
        }
    }
}
