package io.github.khopland.varde.spring;

import javax.sql.DataSource;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeBinding;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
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
        ObjectProvider<TopicExtension> extensionProviders,
        ObjectProvider<BatchContextRegistration<?>> batchContextProviders,
        ObjectProvider<Varde.TopicRegistration<?>> topicRegistrations,
        ObjectProvider<VardeConfigurer> configurers
    ) {
        DataSource dataSource = VardeDataSources.resolve(beanFactory, properties, qualifiedDataSource, defaultDataSource);
        Varde.Builder builder = Varde.builder(dataSource)
            .migrateSchema(properties.isMigrateSchema())
            .schema(properties.getSchema())
            .synchronousCommit(properties.isSynchronousCommit())
            .reindexInterval(properties.getReindexInterval())
            .reindexBloatThreshold(properties.getReindexBloatThreshold())
            .listenNotifications(properties.isListenNotifications())
            .processingEnabled(properties.getProcessing().isEnabled())
            .startNewTopicsPaused(properties.isStartNewTopicsPaused())
            .heartbeatInterval(properties.getHeartbeatInterval())
            .nodeLease(properties.getNodeLease())
            .nodeRetention(properties.getNodeRetention())
            .shutdownDrainTimeout(properties.getShutdownDrainTimeout())
            .maxDbInFlight(properties.getMaxDbInFlight())
            .maxPayloadBytes(properties.getMaxPayloadBytes())
            .transactionBinding(new SpringTransactionBinding(dataSource));

        if (!properties.getProcessing().getInclude().isEmpty()) {
            builder.includeTopics(properties.getProcessing().getInclude());
        }
        if (!properties.getProcessing().getExclude().isEmpty()) {
            builder.excludeTopics(properties.getProcessing().getExclude());
        }
        if (!properties.getMdcHeaders().isEmpty()) {
            builder.observer(VardeObserver.mdc(properties.getMdcHeaders()));
        }

        if (heartbeatPool != null && heartbeatPool.dataSource() != null) {
            builder.heartbeatDataSource(heartbeatPool.dataSource());
        }

        if (properties.getNodeName() != null && !properties.getNodeName().isBlank()) {
            builder.nodeName(properties.getNodeName());
        }

        // Register ALL PayloadCodecs, VardeObserver, TopicExtension, BatchContextRegistration, and TopicRegistration beans
        codecProviders.orderedStream().forEach(builder::codecs);
        observerProviders.orderedStream().forEach(builder::observer);
        extensionProviders.orderedStream().forEach(builder::extension);
        batchContextProviders.orderedStream().forEach(builder::batchContext);
        topicRegistrations.orderedStream().forEach(builder::topic);
        configurers.orderedStream().forEach(c -> c.configure(builder));

        // Apply per-topic YAML overrides after all configurers have registered their topics
        properties.getTopics().forEach((topicName, override) ->
            builder.overrideTopicOptions(topicName, override::applyTo));

        return builder.build();
    }

    @Bean
    @ConditionalOnMissingBean
    public VardeLifecycle vardeLifecycle(
        Varde varde,
        VardeProperties properties,
        ObjectProvider<VardeBinding> bindings
    ) {
        return new VardeLifecycle(varde, properties.isAutoStart(), bindings);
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
