package io.github.khopland.varde.tidemark.spring;

import java.util.Objects;
import javax.sql.DataSource;

import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.publish.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.tidemark.VardeFeedExtension;
import io.github.khopland.varde.tidemark.VardePublishedFeeds;
import io.github.khopland.varde.tidemark.VardeTidemark;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;

/**
 * Spring Boot 4 auto-configuration bridging Varde and Tidemark:
 *
 * <ul>
 *   <li>Registers {@link VardeFeedExtension} so Tidemark feed handlers can obtain
 *       {@link io.github.khopland.varde.tidemark.VardeFeedTasks} and {@link Varde.Pusher} via
 *       {@link io.github.khopland.tidemark.FeedContext#get(Class)}.</li>
 *   <li>When {@code tidemark-publish} and {@code tidemark-spring-boot-starter} are also present,
 *       registers a {@link TransactionBinding} composing Tidemark's {@code SpringTransactionBinding}
 *       with {@link VardePublishedFeeds#transactionBinding(Varde, TransactionBinding)} so
 *       {@code PublishedFeed.append(...)} automatically joins both Spring {@code @Transactional}
 *       transactions and Varde task completions.</li>
 * </ul>
 */
@AutoConfiguration(
    afterName = "io.github.khopland.varde.spring.VardeAutoConfiguration",
    beforeName = {
        "io.github.khopland.tidemark.spring.TidemarkPublishAutoConfiguration",
        "io.github.khopland.tidemark.spring.TidemarkAutoConfiguration"
    }
)
@ConditionalOnClass({Feeds.class, Varde.class})
@ConditionalOnBean(Varde.class)
@ConditionalOnProperty(prefix = "tidemark", name = "enabled", havingValue = "true", matchIfMissing = true)
public class VardeTidemarkAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public VardeFeedExtension vardeFeedExtension(Varde varde) {
        return VardeTidemark.extension(varde);
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = {
        "io.github.khopland.tidemark.publish.PublishedFeeds",
        "io.github.khopland.tidemark.spring.SpringTransactionBinding",
        "org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy"
    })
    @ConditionalOnBean(DataSource.class)
    static class PublishedFeedsConfiguration {

        @Bean
        @ConditionalOnMissingBean(TransactionBinding.class)
        TransactionBinding vardeTidemarkTransactionBinding(
            Varde varde,
            BeanFactory beanFactory,
            Environment environment
        ) {
            DataSource dataSource = resolveDataSource(beanFactory, environment);
            TransactionBinding springBinding =
                new io.github.khopland.tidemark.spring.SpringTransactionBinding(dataSource);
            return VardePublishedFeeds.transactionBinding(varde, springBinding);
        }

        private static DataSource resolveDataSource(BeanFactory beanFactory, Environment environment) {
            String name = Binder.get(environment).bind("tidemark.data-source", String.class).orElse(null);
            DataSource dataSource = name != null && !name.isBlank()
                ? beanFactory.getBean(name, DataSource.class)
                : beanFactory.getBean(DataSource.class);
            while (dataSource instanceof TransactionAwareDataSourceProxy proxy) {
                dataSource = Objects.requireNonNull(proxy.getTargetDataSource(), "targetDataSource");
            }
            return dataSource;
        }
    }
}
