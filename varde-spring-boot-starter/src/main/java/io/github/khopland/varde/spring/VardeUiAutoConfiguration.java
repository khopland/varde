package io.github.khopland.varde.spring;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.function.Consumer;
import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.ui.VardeUiServer;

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
import org.springframework.context.annotation.Configuration;

/**
 * Auto-configures {@link VardeUiServer} when {@code varde-ui} is on the classpath and
 * {@code varde.ui.enabled=true}. With {@code varde-workflow} on the classpath and a {@link VardeWorkflows} bean, the
 * dashboard's workflow pages can also cancel, terminate, revive, retry and rerun runs.
 */
@AutoConfiguration(after = {VardeAutoConfiguration.class, VardeFeedAutoConfiguration.class, VardeWorkflowAutoConfiguration.class})
@ConditionalOnClass(VardeUiServer.class)
@ConditionalOnBean({Varde.class, DataSource.class})
@ConditionalOnProperty(prefix = "varde.ui", name = "enabled", havingValue = "true")
@EnableConfigurationProperties({VardeProperties.class, VardeUiProperties.class})
public class VardeUiAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public VardeUiServer vardeUiServer(
        Varde varde,
        BeanFactory beanFactory,
        @VardeDataSource ObjectProvider<DataSource> qualifiedDataSource,
        ObjectProvider<DataSource> defaultDataSource,
        VardeProperties properties,
        VardeUiProperties ui,
        ObjectProvider<UiBuilderCustomizer> customizers,
        ObjectProvider<VardeUiConfigurer> configurers
    ) {
        DataSource dataSource = VardeDataSources.resolve(beanFactory, properties, qualifiedDataSource, defaultDataSource);
        VardeUiServer.Builder builder = VardeUiServer.builder(varde, dataSource)
            .host(ui.getHost())
            .port(ui.getPort())
            .allowedHosts(ui.getAllowedHosts())
            .requestTimeout(ui.getRequestTimeout())
            .maxConcurrentRequests(ui.getMaxConcurrentRequests());
        String token = ui.getBearerToken();
        if (token != null && !token.isBlank()) {
            byte[] expected = ("Bearer " + token).getBytes(StandardCharsets.UTF_8);
            builder.authorizer(ex -> {
                String auth = ex.getRequestHeaders().getFirst("Authorization");
                return auth != null && MessageDigest.isEqual(expected, auth.getBytes(StandardCharsets.UTF_8));
            });
        }
        customizers.orderedStream().forEach(customizer -> customizer.accept(builder));
        configurers.orderedStream().forEach(configurer -> configurer.configure(builder));
        return builder.build();
    }

    /** Adjusts the {@link VardeUiServer.Builder} before the server is built; used to keep optional modules optional. */
    @FunctionalInterface
    interface UiBuilderCustomizer extends Consumer<VardeUiServer.Builder> {}

    /** Mounts the workflow admin actions when {@code varde-workflow} is present; without it the class is never loaded. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(VardeWorkflows.class)
    static class FlowsUiConfiguration {

        @Bean
        UiBuilderCustomizer vardeUiFlowsCustomizer(ObjectProvider<VardeWorkflows> flows) {
            return builder -> flows.ifAvailable(builder::workflows);
        }
    }

    /** Mounts the live feed admin actions when {@code varde-feed} is present; without it the class is never loaded. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(VardeFeeds.class)
    static class FeedsUiConfiguration {

        @Bean
        UiBuilderCustomizer vardeUiFeedsCustomizer(ObjectProvider<VardeFeeds> feeds) {
            return builder -> feeds.ifAvailable(builder::feeds);
        }
    }

    @Bean
    @ConditionalOnMissingBean(name = "vardeUiLifecycle")
    public SmartLifecycle vardeUiLifecycle(VardeUiServer server, VardeProperties properties) {
        return new ManagedLifecycle(properties.isAutoStart(), Integer.MAX_VALUE - 80, server::start, server::close);
    }
}
