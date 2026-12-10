package io.github.khopland.varde.spring;

import javax.sql.DataSource;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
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
public class VardeAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public Varde varde(
        DataSource dataSource,
        VardeProperties properties,
        @Nullable VardeHeartbeatPool heartbeatPool,
        ObjectProvider<PayloadCodecs> codecProviders,
        ObjectProvider<VardeObserver> observerProviders,
        ObjectProvider<VardeConfigurer> configurers
    ) {
        Varde.Builder builder = Varde.builder(dataSource)
            .migrateSchema(properties.isMigrateSchema())
            .managePartitions(properties.isManagePartitions())
            .listenNotifications(properties.isListenNotifications())
            .heartbeatInterval(properties.getHeartbeatInterval())
            .nodeLease(properties.getNodeLease())
            .shutdownDrainTimeout(properties.getShutdownDrainTimeout())
            .maxDbInFlight(properties.getMaxDbInFlight())
            .maxPayloadBytes(properties.getMaxPayloadBytes())
            .transactionBinding(new SpringTransactionBinding(dataSource));

        if (heartbeatPool != null && heartbeatPool.dataSource() != null) {
            builder.heartbeatDataSource(heartbeatPool.dataSource());
        }

        if (properties.getNodeName() != null && !properties.getNodeName().isBlank()) {
            builder.nodeName(properties.getNodeName());
        }

        // Register ALL PayloadCodecs and VardeObserver beans in order
        codecProviders.orderedStream().forEach(builder::codecs);
        observerProviders.orderedStream().forEach(builder::observer);
        configurers.orderedStream().forEach(c -> c.configure(builder));

        return builder.build();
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
