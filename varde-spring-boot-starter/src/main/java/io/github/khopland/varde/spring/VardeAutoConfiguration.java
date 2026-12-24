package io.github.khopland.varde.spring;

import javax.sql.DataSource;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.PipelineHandler;
import io.github.khopland.varde.RetentionPurgeCallback;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicHandlers;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.jspecify.annotations.Nullable;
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
import org.springframework.transaction.ConfigurableTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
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

    @Bean
    @ConditionalOnMissingBean
    public Varde varde(
        BeanFactory beanFactory,
        @VardeDataSource ObjectProvider<DataSource> qualifiedDataSource,
        ObjectProvider<DataSource> defaultDataSource,
        VardeProperties properties,
        @Nullable VardeHeartbeatPool heartbeatPool,
        ObjectProvider<PayloadCodecs> codecProviders,
        ObjectProvider<VardeObserver> observerProviders,
        ObjectProvider<RetentionPurgeCallback> purgeCallbackProviders,
        ObjectProvider<TopicExtension> extensionProviders,
        ObjectProvider<BatchContextRegistration<?>> batchContextProviders,
        ObjectProvider<VardeConfigurer> configurers
    ) {
        DataSource dataSource = VardeDataSources.resolve(beanFactory, properties, qualifiedDataSource, defaultDataSource);
        Varde.Builder builder = Varde.builder(dataSource)
            .migrateSchema(properties.isMigrateSchema())
            .schema(properties.getSchema())
            .synchronousCommit(properties.isSynchronousCommit())
            .listenNotifications(properties.isListenNotifications())
            .listenUrl(properties.getListenUrl())
            .processingEnabled(properties.getProcessing().isEnabled())
            .startNewTopicsPaused(properties.isStartNewTopicsPaused())
            .heartbeatInterval(properties.getHeartbeatInterval())
            .nodeLease(properties.getNodeLease())
            .nodeRetention(properties.getNodeRetention())
            .batchRetention(properties.getBatchRetention())
            .adminHistoryRetention(properties.getAdminHistoryRetention())
            .shutdownDrainTimeout(properties.getShutdownDrainTimeout())
            .maxPayloadBytes(properties.getMaxPayloadBytes())
            .transactionBinding(new SpringTransactionBinding(dataSource));

        if (properties.getMaxDbInFlight() != null) {
            builder.maxDbInFlight(properties.getMaxDbInFlight());
        }
        if (!properties.getProcessing().getInclude().isEmpty()) {
            builder.includeTopics(properties.getProcessing().getInclude());
        }
        if (!properties.getProcessing().getExclude().isEmpty()) {
            builder.excludeTopics(properties.getProcessing().getExclude());
        }
        if (!properties.getMdcHeaders().isEmpty()) {
            builder.observer(VardeObserver.mdc(properties.getMdcHeaders()));
        }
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
    @ConditionalOnMissingBean
    public VardeLifecycle vardeLifecycle(Varde varde, VardeProperties properties) {
        return new VardeLifecycle(varde, properties.isAutoStart());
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
