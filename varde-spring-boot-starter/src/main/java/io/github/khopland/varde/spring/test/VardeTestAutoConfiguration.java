package io.github.khopland.varde.spring.test;

import java.time.Duration;
import java.util.List;

import io.github.khopland.varde.Retention;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.crypto.PostgresKeyStore;
import io.github.khopland.varde.crypto.VardeCrypto;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.flow.FlowTester;
import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.junit.VardeTestClock;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.recurring.VardeScheduler;
import io.github.khopland.varde.spring.VardeAutoConfiguration;
import io.github.khopland.varde.spring.VardeConfigurer;
import io.github.khopland.varde.spring.VardeCryptoAutoConfiguration;
import io.github.khopland.varde.spring.VardeFeedAutoConfiguration;
import io.github.khopland.varde.spring.VardeFlowAutoConfiguration;
import io.github.khopland.varde.spring.VardeRecurringAutoConfiguration;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;

/**
 * Test auto-configuration imported by {@link VardeTest}: a movable {@link VardeTestClock} wired into
 * the auto-configured {@link Varde} (and {@link VardeScheduler}), plus a {@link VardeTester} bean, and a
 * {@link FlowTester} bean when {@code varde-flow} is present. {@link VardeTester#reset()} also resets the companion
 * modules that are present: workflow runs, feed state and published feed events, and {@code varde-crypto}'s keys.
 */
@AutoConfiguration(after = {
    VardeAutoConfiguration.class,
    VardeRecurringAutoConfiguration.class,
    VardeFlowAutoConfiguration.class,
    VardeFeedAutoConfiguration.class,
    VardeCryptoAutoConfiguration.class
})
@ConditionalOnClass(VardeTester.class)
@ConditionalOnBean(Varde.class)
public class VardeTestAutoConfiguration {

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
        tester.addResetHook(() -> {
            List<String> tables = hooks.stream().flatMap(hook -> hook.tablesToWipe().stream()).toList();
            if (!tables.isEmpty()) {
                tester.wipeTables(tables);
            }
        });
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
    @ConditionalOnClass(VardeFlows.class)
    static class FlowTestConfiguration {

        /**
         * Lazy, and not conditional on the {@link VardeFlows} bean: {@code @VardeTest} imports this configuration
         * before the flow auto-configuration defines it. Injecting it without a {@code VardeFlows} bean fails then.
         */
        @Bean
        @Lazy
        @ConditionalOnMissingBean
        @ConditionalOnProperty(name = {"varde.enabled", "varde.flow.enabled"}, havingValue = "true", matchIfMissing = true)
        FlowTester flowTester(ObjectProvider<VardeFlows> flows, VardeTester tester) {
            return FlowTester.of(flows.getObject(), tester);
        }

        /** Runs, their journals, signals and state go with every reset; their driver tasks go with the tasks. */
        @Bean
        VardeTestHook vardeFlowsTestHook(ObjectProvider<VardeFlows> flows) {
            return new VardeTestHook() {
                @Override
                public List<String> tablesToWipe() {
                    return flows.getIfAvailable() != null
                        ? List.of("flow_signal", "flow_state", "flow_event", "flow_run")
                        : List.of();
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

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({VardeCrypto.class, PostgresKeyStore.class})
    static class CryptoTestConfiguration {

        /** Subjects' keys, shredded ones included, so a subject shredded in one test can be used in the next. */
        @Bean
        VardeTestHook vardeCryptoTestHook(ObjectProvider<PostgresKeyStore> keyStore) {
            return new VardeTestHook() {
                @Override
                public List<String> tablesToWipe() {
                    return keyStore.getIfAvailable() != null ? List.of("crypto_key") : List.of();
                }
            };
        }
    }
}
