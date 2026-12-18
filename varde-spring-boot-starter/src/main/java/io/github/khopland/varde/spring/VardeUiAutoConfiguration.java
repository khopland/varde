package io.github.khopland.varde.spring;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import javax.sql.DataSource;

import io.github.khopland.varde.Varde;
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

/**
 * Auto-configures {@link VardeUiServer} when {@code varde-ui} is on the classpath and
 * {@code varde.ui.enabled=true}.
 */
@AutoConfiguration(after = VardeAutoConfiguration.class)
@ConditionalOnClass(VardeUiServer.class)
@ConditionalOnBean({Varde.class, DataSource.class})
@ConditionalOnProperty(prefix = "varde.ui", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(VardeProperties.class)
public class VardeUiAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public VardeUiServer vardeUiServer(
        Varde varde,
        BeanFactory beanFactory,
        @VardeDataSource ObjectProvider<DataSource> qualifiedDataSource,
        ObjectProvider<DataSource> defaultDataSource,
        VardeProperties properties
    ) {
        DataSource dataSource = VardeDataSources.resolve(beanFactory, properties, qualifiedDataSource, defaultDataSource);
        VardeProperties.Ui ui = properties.getUi();
        VardeUiServer.Builder builder = VardeUiServer.builder(varde, dataSource)
            .host(ui.getHost())
            .port(ui.getPort())
            .allowedHosts(ui.getAllowedHosts());
        String token = ui.getBearerToken();
        if (token != null && !token.isBlank()) {
            byte[] expected = ("Bearer " + token).getBytes(StandardCharsets.UTF_8);
            builder.authorizer(ex -> {
                String auth = ex.getRequestHeaders().getFirst("Authorization");
                return auth != null && MessageDigest.isEqual(expected, auth.getBytes(StandardCharsets.UTF_8));
            });
        }
        return builder.build();
    }

    @Bean
    @ConditionalOnMissingBean(name = "vardeUiLifecycle")
    public SmartLifecycle vardeUiLifecycle(VardeUiServer server, VardeProperties properties) {
        return new SmartLifecycle() {
            private volatile boolean running = false;

            @Override
            public boolean isAutoStartup() {
                return properties.isAutoStart();
            }

            @Override
            public void start() {
                server.start();
                running = true;
            }

            @Override
            public void stop() {
                running = false;
                server.close();
            }

            @Override
            public boolean isRunning() {
                return running;
            }

            @Override
            public int getPhase() {
                return Integer.MAX_VALUE - 80;
            }
        };
    }
}
