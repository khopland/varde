package io.github.khopland.varde.tidemark;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.DataSource;

import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.PublishedFeeds;
import io.github.khopland.tidemark.publish.TransactionBinding;
import io.github.khopland.tidemark.spring.SpringTransactionBinding;
import io.github.khopland.tidemark.spring.TidemarkAutoConfiguration;
import io.github.khopland.tidemark.spring.TidemarkPublishAutoConfiguration;
import io.github.khopland.tidemark.test.MemoryFeed;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.VardeAutoConfiguration;
import io.github.khopland.varde.spring.VardeCommitTransaction;
import io.github.khopland.varde.tidemark.spring.VardeTidemarkAutoConfiguration;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeTidemarkSpringBootTest {

    interface OrderEvents extends PublishedFeed<String> {}

    static final TopicRef<String> PROCESS_ORDER = TopicRef.of("process-order", String.class);
    static final TopicRef<String> TX_COMPLETE_ORDER = TopicRef.of("tx-complete-order", String.class);
    static final TopicRef<String> COMMIT_TX_ORDER = TopicRef.of("commit-tx-order", String.class);

    private final ApplicationContextRunner unitRunner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(
            VardeAutoConfiguration.class,
            VardeTidemarkAutoConfiguration.class,
            TidemarkPublishAutoConfiguration.class,
            TidemarkAutoConfiguration.class
        ))
        .withPropertyValues("varde.auto-start=false", "tidemark.auto-start=false")
        .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"));

    @Test
    void autoConfiguresExtensionAndTransactionBindingWhenAllModulesPresent() {
        unitRunner.run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx).hasSingleBean(VardeFeedExtension.class);
            assertThat(ctx).hasSingleBean(TransactionBinding.class);
            assertThat(ctx).hasSingleBean(Feeds.class);
            assertThat(ctx).hasSingleBean(PublishedFeeds.class);
        });
    }

    @Test
    void backsOffPublishedFeedsBindingWhenTidemarkPublishIsAbsent() {
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeAutoConfiguration.class,
                VardeTidemarkAutoConfiguration.class,
                TidemarkAutoConfiguration.class
            ))
            .withClassLoader(new FilteredClassLoader(PublishedFeeds.class, TransactionBinding.class))
            .withPropertyValues("varde.auto-start=false", "tidemark.auto-start=false")
            .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"))
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(VardeFeedExtension.class);
                assertThat(ctx).hasSingleBean(Feeds.class);
            });
    }

    @Test
    void backsOffPublishedFeedsBindingWhenTidemarkStarterIsAbsent() {
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeAutoConfiguration.class,
                VardeTidemarkAutoConfiguration.class
            ))
            .withClassLoader(new FilteredClassLoader(SpringTransactionBinding.class))
            .withPropertyValues("varde.auto-start=false")
            .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"))
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(VardeFeedExtension.class);
                assertThat(ctx).doesNotHaveBean(TransactionBinding.class);
            });
    }

    @Test
    void backsOffWhenTidemarkOrVardeDisabled() {
        unitRunner.withPropertyValues("tidemark.enabled=false").run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx).hasSingleBean(Varde.class);
            assertThat(ctx).doesNotHaveBean(VardeFeedExtension.class);
            assertThat(ctx).doesNotHaveBean(TransactionBinding.class);
        });

        unitRunner.withPropertyValues("varde.enabled=false").run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx).doesNotHaveBean(Varde.class);
            assertThat(ctx).doesNotHaveBean(VardeFeedExtension.class);
            assertThat(ctx).doesNotHaveBean(TransactionBinding.class);
        });
    }

    @Test
    void backsOffWhenUserDeclaresOwnExtensionOrBinding() {
        TransactionBinding custom = TransactionBinding.NONE;
        unitRunner
            .withBean("customBinding", TransactionBinding.class, () -> custom)
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx.getBean(TransactionBinding.class)).isSameAs(custom);
            });
    }

    @Test
    void resolvesNamedTidemarkDataSourceAndUnwrapsTransactionAwareProxy() {
        DataSource realDs = new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused");
        DataSource wrappedDs = new org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy(realDs);
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeAutoConfiguration.class,
                VardeTidemarkAutoConfiguration.class,
                TidemarkPublishAutoConfiguration.class,
                TidemarkAutoConfiguration.class
            ))
            .withPropertyValues(
                "varde.auto-start=false",
                "tidemark.auto-start=false",
                "tidemark.data-source=tidemarkDs"
            )
            .withBean("primaryDs", DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/other"),
                bd -> bd.setPrimary(true))
            .withBean("tidemarkDs", DataSource.class, () -> wrappedDs)
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(VardeFeedExtension.class);
                assertThat(ctx).hasSingleBean(TransactionBinding.class);
                assertThat(ctx).hasSingleBean(PublishedFeeds.class);
            });
    }

    @Test
    void endToEndSpringBootAutoConfigurationBridgesFeedsTasksPublishedEventsAndSpringTransactions() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            MemoryFeed<String> source = MemoryFeed.of();
            List<String> shipped = new CopyOnWriteArrayList<>();

            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                    DataSourceTransactionManagerAutoConfiguration.class,
                    VardeAutoConfiguration.class,
                    VardeTidemarkAutoConfiguration.class,
                    TidemarkPublishAutoConfiguration.class,
                    TidemarkAutoConfiguration.class
                ))
                .withPropertyValues(
                    "tidemark.read-in-background=false",
                    "varde.heartbeat-interval=250ms",
                    "varde.node-lease=2s"
                )
                .withBean(DataSource.class, db::dataSource)
                .withUserConfiguration(AppConfig.class)
                .withBean("orderSource", MemoryFeed.class, () -> source)
                .withBean("shippedCollector", List.class, () -> shipped)
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();

                    Varde varde = ctx.getBean(Varde.class);
                    Feeds feeds = ctx.getBean(Feeds.class);
                    PublishedFeeds published = ctx.getBean(PublishedFeeds.class);
                    OrderEvents orderEvents = published.publisher(OrderEvents.class);
                    TransactionTemplate tx = new TransactionTemplate(ctx.getBean(PlatformTransactionManager.class));

                    try (VardeTester tester = VardeTester.of(varde)) {
                        // 1. Feed -> VardeFeedTasks (auto-registered via VardeFeedExtension) -> Varde handler -> PublishedFeed
                        source.append(List.of("order-1", "fail-2", "order-3"));
                        feeds.readDue("orders-feed");

                        tester.drain(PROCESS_ORDER);
                        feeds.pollNow();
                        feeds.readDue();
                        assertThat(shipped).containsExactlyInAnyOrder("order-1=processed", "order-3=processed");

                        // 2. Spring @Transactional rollback rolls back PublishedFeed append too
                        assertThatThrownBy(() -> tx.executeWithoutResult(_ -> {
                            orderEvents.append("rolled-back", "nope");
                            throw new RuntimeException("boom");
                        })).hasMessage("boom");
                        tx.executeWithoutResult(_ -> orderEvents.append("tx-ok", "committed"));
                        feeds.pollNow();
                        feeds.readDue();
                        assertThat(shipped).contains("tx-ok=committed").doesNotContain("rolled-back=nope");

                        // 3. Handler using Spring @Transactional + task.complete() commits event & task together
                        varde.push(TX_COMPLETE_ORDER, "jpa-like-1", "ok");
                        varde.push(TX_COMPLETE_ORDER, "jpa-fail-2", "fail");
                        tester.drain(TX_COMPLETE_ORDER);
                        feeds.pollNow();
                        feeds.readDue();
                        assertThat(shipped)
                            .contains("jpa-like-1=tx-completed")
                            .doesNotContain("jpa-fail-2=tx-completed");

                        // 4. Handler using VardeCommitTransaction.bind(...) inside task.onCommit
                        varde.push(COMMIT_TX_ORDER, "hook-1", "ok");
                        tester.drain(COMMIT_TX_ORDER);
                        feeds.pollNow();
                        feeds.readDue();
                        assertThat(shipped).contains("hook-1=commit-tx");
                    }
                });
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class AppConfig {

        @Bean
        FeedSpec<String> ordersFeed(MemoryFeed<String> orderSource) {
            return FeedSpec.named("orders-feed")
                .from(orderSource)
                .forEach((entry, ctx) -> ctx.get(VardeFeedTasks.class).push(PROCESS_ORDER, entry.value(), entry.value()));
        }

        @Bean
        FeedPublication<String> orderEventsPublication(List<String> shippedCollector) {
            return FeedPublication.of(OrderEvents.class)
                .to("collect", events -> events.forEach(e -> shippedCollector.add(e.key() + "=" + e.value())));
        }

        @Bean
        TopicHandler<String> processOrderHandler(PublishedFeeds publishedFeeds) {
            OrderEvents events = publishedFeeds.publisher(OrderEvents.class);
            return new TopicHandler<>() {
                @Override public TopicRef<String> topic() { return PROCESS_ORDER; }
                @Override public void configure(TopicOptions.Builder options) { options.retryPolicy(RetryPolicy.none()); }
                @Override
                public Decision handle(Task<String> task) {
                    events.append(task.identifier(), "processed");
                    return task.identifier().startsWith("fail")
                        ? Decision.deadLetter("failed")
                        : Decision.success();
                }
            };
        }

        @Bean
        TopicHandler<String> txCompleteOrderHandler(
            PublishedFeeds publishedFeeds,
            PlatformTransactionManager txManager
        ) {
            OrderEvents events = publishedFeeds.publisher(OrderEvents.class);
            TransactionTemplate tx = new TransactionTemplate(txManager);
            return new TopicHandler<>() {
                @Override public TopicRef<String> topic() { return TX_COMPLETE_ORDER; }
                @Override public void configure(TopicOptions.Builder options) { options.retryPolicy(RetryPolicy.none()); }
                @Override
                public Decision handle(Task<String> task) {
                    tx.executeWithoutResult(_ -> {
                        events.append(task.identifier(), "tx-completed");
                        task.complete();
                        if ("fail".equals(task.payload())) {
                            throw new IllegalStateException("rollback-tx");
                        }
                    });
                    return Decision.success();
                }
            };
        }

        @Bean
        TopicHandler<String> commitTxOrderHandler(
            PublishedFeeds publishedFeeds,
            VardeCommitTransaction commitTx
        ) {
            OrderEvents events = publishedFeeds.publisher(OrderEvents.class);
            return new TopicHandler<>() {
                @Override public TopicRef<String> topic() { return COMMIT_TX_ORDER; }
                @Override public void configure(TopicOptions.Builder options) { options.retryPolicy(RetryPolicy.none()); }
                @Override
                public Decision handle(Task<String> task) {
                    task.onCommit(commitTx.bind(() -> events.append(task.identifier(), "commit-tx")));
                    return Decision.success();
                }
            };
        }
    }
}
