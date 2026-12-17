package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.VardeScheduler;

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
 * registering all {@link RecurringSchedule} beans automatically.
 */
@AutoConfiguration(after = VardeAutoConfiguration.class)
@ConditionalOnClass(VardeScheduler.class)
@ConditionalOnBean({Varde.class, DataSource.class})
@ConditionalOnProperty(prefix = "varde.recurring", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(VardeProperties.class)
public class VardeRecurringAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public VardeScheduler vardeScheduler(
        BeanFactory beanFactory,
        @VardeDataSource ObjectProvider<DataSource> qualifiedDataSource,
        ObjectProvider<DataSource> defaultDataSource,
        Varde varde,
        VardeProperties properties,
        ObjectProvider<PayloadCodecs> codecProviders
    ) {
        DataSource dataSource = VardeDataSources.resolve(beanFactory, properties, qualifiedDataSource, defaultDataSource);
        List<PayloadCodecs> all = codecProviders.orderedStream().toList();
        return new VardeScheduler(
            dataSource,
            varde,
            PayloadCodecs.chain(all),
            // Share the engine's (possibly simulated) DB clock so test clock moves also fire schedules
            varde instanceof VardeEngine engine ? engine::clockOffset : () -> Duration.ZERO,
            properties.getRecurring().resolveMigrateSchema(properties.isMigrateSchema())
        );
    }

    @Bean
    @ConditionalOnMissingBean(name = "vardeSchedulerLifecycle")
    public SmartLifecycle vardeSchedulerLifecycle(
        VardeScheduler scheduler,
        VardeProperties properties,
        ObjectProvider<RecurringSchedule<?>> schedules
    ) {
        return new SmartLifecycle() {
            private volatile boolean running = false;

            @Override
            public boolean isAutoStartup() {
                return properties.isAutoStart();
            }

            @Override
            public void start() {
                scheduler.start();
                List<String> registered = new ArrayList<>();
                schedules.orderedStream().forEach(s -> {
                    scheduler.register(s);
                    registered.add(s.name());
                });
                if (properties.getRecurring().isPruneUnregistered()) {
                    scheduler.pruneExcept(registered);
                }
                running = true;
            }

            @Override
            public void stop() {
                running = false;
                scheduler.close();
            }

            @Override
            public boolean isRunning() {
                return running;
            }

            @Override
            public int getPhase() {
                return Integer.MAX_VALUE - 90;
            }
        };
    }
}
