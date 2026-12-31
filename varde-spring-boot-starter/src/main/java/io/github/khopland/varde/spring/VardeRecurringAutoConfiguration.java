package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.SchedulerObserver;
import io.github.khopland.varde.recurring.VardeScheduler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configures {@link VardeScheduler} when {@code varde-recurring} is on the classpath,
 * registering all {@link RecurringSchedule} beans and {@link VardeScheduled} methods automatically.
 */
@AutoConfiguration(after = VardeAutoConfiguration.class)
@ConditionalOnClass(VardeScheduler.class)
@ConditionalOnBean({Varde.class, DataSource.class})
@ConditionalOnProperty(prefix = "varde.recurring", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties({VardeProperties.class, VardeRecurringProperties.class})
public class VardeRecurringAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(VardeRecurringAutoConfiguration.class);

    @Bean
    @ConditionalOnMissingBean
    public VardeScheduler vardeScheduler(
        BeanFactory beanFactory,
        @VardeDataSource ObjectProvider<DataSource> qualifiedDataSource,
        ObjectProvider<DataSource> defaultDataSource,
        Varde varde,
        VardeProperties properties,
        VardeRecurringProperties recurring,
        ObjectProvider<PayloadCodecs> codecProviders,
        ObjectProvider<SchedulerObserver> observers
    ) {
        DataSource dataSource = VardeDataSources.resolve(beanFactory, properties, qualifiedDataSource, defaultDataSource);
        List<PayloadCodecs> all = codecProviders.orderedStream().toList();
        return new VardeScheduler(
            dataSource,
            varde,
            PayloadCodecs.chain(all),
            // Share the engine's (possibly simulated) DB clock so test clock moves also fire schedules
            varde instanceof VardeEngine engine ? engine::clockOffset : () -> Duration.ZERO,
            SchedulerObserver.composite(observers.orderedStream().toList())
        );
    }

    @Bean
    @ConditionalOnMissingBean(name = "vardeSchedulerLifecycle")
    public SmartLifecycle vardeSchedulerLifecycle(
        VardeScheduler scheduler,
        VardeProperties properties,
        VardeRecurringProperties recurring,
        ObjectProvider<RecurringSchedule<?>> schedules,
        ObjectProvider<VardeMethodHandlers> methodHandlers
    ) {
        boolean startScheduler = properties.isAutoStart() && !properties.producerOnly();
        if (properties.producerOnly()) {
            long declared = schedules.orderedStream().count()
                + methodHandlers.stream().mapToLong(found -> found.schedules().size()).sum();
            if (declared > 0 || recurring.isPruneUnregistered()) {
                log.info("Varde is in producer-only mode: VardeScheduler is not started (skipping {} declared schedule(s){})",
                    declared, recurring.isPruneUnregistered() ? " and prune-unregistered" : "");
            }
        }
        return new ManagedLifecycle(startScheduler, VardeLifecycle.PHASE + 10, () -> {
            if (properties.producerOnly()) {
                return;
            }
            Map<String, RecurringSchedule<?>> all = new LinkedHashMap<>();
            schedules.orderedStream().forEach(schedule -> add(all, schedule));
            methodHandlers.ifAvailable(found -> found.schedules().forEach(method -> add(all, schedule(method))));
            all.values().forEach(scheduler::register);
            if (recurring.isPruneUnregistered()) {
                scheduler.pruneExcept(all.keySet());
            }
            // Last, or it may fire what the release before this one registered
            scheduler.start();
        }, scheduler::close);
    }

    private static void add(Map<String, RecurringSchedule<?>> all, RecurringSchedule<?> schedule) {
        if (all.putIfAbsent(schedule.name(), schedule) != null) {
            throw new VardeSetupException("Two schedules have the name " + schedule.name() + ", so only one of them would run.",
                "Give each RecurringSchedule bean and each @VardeScheduled method a name of its own.");
        }
    }

    private static RecurringSchedule<Void> schedule(VardeMethodHandlers.ScheduledMethod m) {
        try {
            TopicRef<Void> topic = TopicRef.of(m.topicName(), Void.class);
            if (m.cron() != null && m.interval() != null) {
                throw new IllegalArgumentException("Exactly one of cron or interval must be set");
            }
            if (m.cron() != null) {
                return RecurringSchedule.cron(m.name(), topic, m.name(), m.cron(), m.zone());
            }
            if (m.interval() != null) {
                return RecurringSchedule.fixedRate(m.name(), topic, m.name(), m.interval());
            }
            throw new IllegalArgumentException("Exactly one of cron or interval must be set");
        } catch (IllegalArgumentException e) {
            throw new VardeSetupException("@VardeScheduled on " + m.method() + " has a schedule that can't be used: "
                + e.getMessage() + ".", "Write a cron expression such as 0 7 * * MON-FRI, or a fixedRate of 1ms or more.", e);
        }
    }
}
