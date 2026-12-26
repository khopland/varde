package io.github.khopland.varde.spring;

import java.time.Duration;
import javax.sql.DataSource;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.PayloadUpcasters;
import io.github.khopland.varde.PipelineHandler;
import io.github.khopland.varde.RetentionPurgeCallback;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicHandlers;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.engine.Debugger;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.ImportRuntimeHints;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ResourceLoader;
import org.springframework.transaction.ConfigurableTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.util.ClassUtils;
import tools.jackson.databind.json.JsonMapper;

/**
 * Spring Boot 4 auto-configuration for Varde.
 */
@AutoConfiguration(afterName = {
    "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
    "org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration",
    "org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration"
})
@ConditionalOnBean(DataSource.class)
@ConditionalOnProperty(prefix = "varde", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(VardeProperties.class)
@ImportRuntimeHints(VardeRuntimeHints.class)
public class VardeAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(VardeAutoConfiguration.class);

    static final Duration DEVTOOLS_DRAIN_TIMEOUT = Duration.ofSeconds(2);
    static final Duration DEVTOOLS_HEARTBEAT_INTERVAL = Duration.ofSeconds(2);
    static final Duration DEVTOOLS_NODE_LEASE = Duration.ofSeconds(6);

    /** Lets a push from an after-commit callback commit by itself, whichever transaction manager the callback is from. */
    @Bean
    static TransactionManagerWatcher vardeTransactionManagerWatcher() {
        return new TransactionManagerWatcher();
    }

    static final class TransactionManagerWatcher implements BeanPostProcessor {
        @Override
        public Object postProcessBeforeInitialization(Object bean, String beanName) {
            if (bean instanceof PlatformTransactionManager && bean instanceof ConfigurableTransactionManager manager) {
                SpringTransactionBinding.watch(manager);
            }
            return bean;
        }
    }

    /** Finds {@link VardeTask} and {@link VardeScheduled} methods. */
    @Bean
    static VardeMethodHandlers vardeMethodHandlers() {
        return new VardeMethodHandlers();
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    public Varde varde(
        BeanFactory beanFactory,
        @VardeDataSource ObjectProvider<DataSource> qualifiedDataSource,
        ObjectProvider<DataSource> defaultDataSource,
        VardeProperties properties,
        Environment environment,
        ResourceLoader resourceLoader,
        @Nullable VardeHeartbeatPool heartbeatPool,
        ObjectProvider<PayloadCodecs> codecProviders,
        ObjectProvider<PayloadUpcasters> upcasterProviders,
        ObjectProvider<VardeObserver> observerProviders,
        ObjectProvider<RetentionPurgeCallback> purgeCallbackProviders,
        ObjectProvider<TopicExtension> extensionProviders,
        ObjectProvider<BatchContextRegistration<?>> batchContextProviders,
        ObjectProvider<VardeConfigurer> configurers
    ) {
        DataSource dataSource = VardeDataSources.resolve(beanFactory, properties, qualifiedDataSource, defaultDataSource);
        boolean devTools = ClassUtils.isPresent(VardeUiAutoConfiguration.DEVTOOLS_CLASS, resourceLoader.getClassLoader());
        // DevTools is left out of a packaged application, so with it a debug port is not one of production
        boolean debugging = properties.getDebugging() != null ? properties.getDebugging()
            : Debugger.startedThisJvm() || (devTools && Debugger.isPossible());
        LifecycleTimings timings =
            resolveTimings(properties, environment, devTools && properties.getDevtools().isFastLifecycle(), debugging);
        if (timings.devToolsApplied()) {
            log.info("Spring Boot DevTools detected: using fast local lifecycle defaults "
                    + "(shutdown-drain-timeout={}, node-lease={}, heartbeat-interval={})", timings.shutdownDrainTimeout(),
                timings.nodeLease() != null ? timings.nodeLease() : Debugger.NODE_LEASE, timings.heartbeatInterval());
        }
        Varde.Builder builder = Varde.builder(dataSource)
            .migrateSchema(properties.isMigrateSchema())
            .schema(properties.getSchema())
            .synchronousCommit(properties.isSynchronousCommit())
            .listenNotifications(properties.isListenNotifications())
            .listenUrl(properties.getListenUrl())
            .processingEnabled(!properties.producerOnly())
            .startNewTopicsPaused(properties.isStartNewTopicsPaused())
            .heartbeatInterval(timings.heartbeatInterval())
            .debugging(debugging)
            .nodeRetention(properties.getNodeRetention())
            .batchRetention(properties.getBatchRetention())
            .adminHistoryRetention(properties.getAdminHistoryRetention())
            .shutdownDrainTimeout(timings.shutdownDrainTimeout())
            .maxPayloadBytes(properties.getMaxPayloadBytes())
            .transactionBinding(new SpringTransactionBinding(dataSource));

        if (timings.nodeLease() != null) {
            builder.nodeLease(timings.nodeLease());
        }
        if (properties.getFailureLogs().isWanted(devTools)) {
            builder.failureLogs(properties.getFailureLogs().settings());
        }
        if (properties.getMaxDbInFlight() != null) {
            builder.maxDbInFlight(properties.getMaxDbInFlight());
        }
        builder.includeTopics(properties.includeTopics());
        builder.excludeTopics(properties.excludeTopics());
        if (!properties.getMdcHeaders().isEmpty()) {
            builder.observer(VardeObserver.mdc(properties.getMdcHeaders()));
        }
        builder.propagateHeaders(properties.getHeaders().propagatedKeys());
        if (properties.getHealth().getMaxTotalQueueSize() != null) {
            builder.maxTotalQueueSize(properties.getHealth().getMaxTotalQueueSize());
        }

        if (heartbeatPool != null && heartbeatPool.dataSource() != null) {
            builder.heartbeatDataSource(heartbeatPool.dataSource());
        }

        if (properties.getNodeName() != null && !properties.getNodeName().isBlank()) {
            builder.nodeName(properties.getNodeName());
        }

        // Apply global topic defaults from varde.defaults.* before handler configure() hooks
        builder.defaultTopicOptions(properties.getDefaults()::applyToBuilder);

        codecProviders.orderedStream().forEach(builder::codecs);
        upcasterProviders.orderedStream().forEach(builder::upcasters);
        observerProviders.orderedStream().forEach(builder::observer);
        purgeCallbackProviders.orderedStream().forEach(builder::retentionPurgeCallback);
        extensionProviders.orderedStream().forEach(builder::extension);
        batchContextProviders.orderedStream().forEach(builder::batchContext);
        configurers.orderedStream().forEach(c -> c.configure(builder));

        // Apply per-topic YAML overrides (varde.topics.<name>.*) after handler configure() hooks
        properties.getTopics().forEach((topicName, override) ->
            builder.overrideTopicOptions(topicName, override::applyTo));

        return builder.build();
    }

    /**
     * Registers all discovered {@link TopicHandler}, {@link KeyTopicHandler},
     * {@link BatchTopicHandler}, {@link PipelineHandler}, and {@link TopicHandlers} beans, and the
     * {@link VardeTask} and {@link VardeScheduled} methods of beans, on
     * {@link Varde} after all singletons have been instantiated (preventing circular DI when
     * handlers inject {@code Varde}) and before {@link VardeLifecycle#start()} freezes registrations.
     */
    @Bean
    public SmartInitializingSingleton vardeTopicHandlerRegistrar(
        Varde varde,
        ObjectProvider<TopicSpec<?>> topicSpecs,
        ObjectProvider<TopicHandlers> topicHandlerGroups,
        VardeMethodHandlers methodHandlers
    ) {
        return () -> {
            methodHandlers.registerOn(varde);
            for (TopicSpec<?> spec : topicSpecs.orderedStream().toList()) {
                registerSpec(varde, spec);
            }
            for (TopicHandlers group : topicHandlerGroups.orderedStream().toList()) {
                for (TopicSpec<?> spec : group) {
                    registerSpec(varde, spec);
                }
            }
        };
    }

    private static void registerSpec(Varde varde, TopicSpec<?> spec) {
        if (spec instanceof TopicHandler<?> || spec instanceof KeyTopicHandler
            || spec instanceof BatchTopicHandler<?> || spec instanceof PipelineHandler<?>) {
            varde.register(spec);
        }
    }

    @Bean
    FailureLogConnection vardeFailureLogConnection(Varde varde) {
        return new FailureLogConnection(varde);
    }

    @Bean
    @ConditionalOnMissingBean
    public VardeLifecycle vardeLifecycle(Varde varde, VardeProperties properties) {
        return new VardeLifecycle(varde, properties.isAutoStart());
    }

    @Bean
    @ConditionalOnMissingBean
    public VardeCommitTransaction vardeCommitTransaction(
        BeanFactory beanFactory,
        @VardeDataSource ObjectProvider<DataSource> qualifiedDataSource,
        ObjectProvider<DataSource> defaultDataSource,
        VardeProperties properties
    ) {
        DataSource dataSource = VardeDataSources.resolve(beanFactory, properties, qualifiedDataSource, defaultDataSource);
        return new VardeCommitTransaction(dataSource);
    }

    /** The node lease is null if it is up to the engine, since the JVM is being debugged. */
    record LifecycleTimings(
        Duration shutdownDrainTimeout,
        Duration heartbeatInterval,
        @Nullable Duration nodeLease,
        boolean devToolsApplied
    ) {}

    static LifecycleTimings resolveTimings(
        VardeProperties properties, Environment environment, boolean devToolsFast, boolean debugging
    ) {
        boolean ownLease = environment.containsProperty("varde.node-lease")
            || !properties.getNodeLease().equals(new VardeProperties().getNodeLease());
        if (!devToolsFast) {
            return new LifecycleTimings(
                properties.getShutdownDrainTimeout(),
                properties.getHeartbeatInterval(),
                ownLease || !debugging ? properties.getNodeLease() : null,
                false
            );
        }
        boolean applied = false;
        Duration drain = properties.getShutdownDrainTimeout();
        if (!environment.containsProperty("varde.shutdown-drain-timeout")) {
            drain = DEVTOOLS_DRAIN_TIMEOUT;
            applied = true;
        }
        Duration heartbeat = properties.getHeartbeatInterval();
        if (!environment.containsProperty("varde.heartbeat-interval")) {
            heartbeat = DEVTOOLS_HEARTBEAT_INTERVAL;
            applied = true;
        }
        Duration lease = properties.getNodeLease();
        if (!ownLease && debugging) {
            lease = null;
        } else if (!ownLease && DEVTOOLS_NODE_LEASE.compareTo(heartbeat.multipliedBy(2)) >= 0) {
            lease = DEVTOOLS_NODE_LEASE;
            applied = true;
        }
        return new LifecycleTimings(drain, heartbeat, lease, applied);
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "tools.jackson.databind.json.JsonMapper")
    static class JacksonConfiguration {
        @Bean
        @Order(Ordered.LOWEST_PRECEDENCE)
        @ConditionalOnMissingBean(JacksonPayloadCodecs.class)
        JacksonPayloadCodecs vardeJacksonPayloadCodecs(ObjectProvider<JsonMapper> jsonMapper) {
            return new JacksonPayloadCodecs(jsonMapper.getIfAvailable(() -> JsonMapper.builder().build()));
        }
    }
}
