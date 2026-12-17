package io.github.khopland.varde.spring;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import javax.sql.DataSource;

import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.FeedFormat;
import io.github.khopland.varde.feed.FeedPage;
import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.PublishedFeed;
import io.github.khopland.varde.feed.VardeFeeds;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.boot.autoconfigure.AutoConfigurationPackages;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.http.RequestEntity;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerResponse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hamcrest.Matchers.startsWith;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** A {@link FeedPublication} bean is registered, joined to {@code @Transactional} and sent to its sink, and served if exposed. */
class PublishedFeedEndpointsTest {

    interface OrderEvents extends PublishedFeed<OrderPaid> {}

    /** Found by the scan, but nothing appends to it, so it needs no publication. */
    interface UnusedEvents extends PublishedFeed<String> {}

    record OrderPaid(String orderId, long cents) {}

    private static EmbeddedPostgres pg;
    private static HikariDataSource dataSource;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder().setServerConfig("fsync", "off").start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(pg.getJdbcUrl("postgres", "postgres"));
        cfg.setMaximumPoolSize(10);
        dataSource = new HikariDataSource(cfg);
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        dataSource.close();
        pg.close();
    }

    private WebApplicationContextRunner app() {
        return new WebApplicationContextRunner()
            .withInitializer(ctx -> AutoConfigurationPackages.register(
                (BeanDefinitionRegistry) ctx.getBeanFactory(), getClass().getPackageName()))
            .withConfiguration(AutoConfigurations.of(
                VardeAutoConfiguration.class, VardeFeedAutoConfiguration.class))
            .withUserConfiguration(Config.class)
            .withPropertyValues(
                "varde.dedicated-heartbeat-pool=false",
                "varde.feed.feeds.order-events-to-list.poll-interval=1h");
    }

    @Test
    void nothingIsServedUntilTheApplicationExposesIt() {
        app().run(ctx -> {
            assertThat(ctx).hasNotFailed();
            MockMvcBuilders.webAppContextSetup(ctx).build().perform(get("/feeds/orders")).andExpect(status().isNotFound());
        });
    }

    @Test
    void aControllerAnswersWithItsOwnChecksAndPath() {
        app().withUserConfiguration(OrdersController.class).run(ctx -> {
            MockMvc mvc = MockMvcBuilders.webAppContextSetup(ctx).build();
            mvc.perform(get("/mine")).andExpect(status().isForbidden());
            String etag = mvc.perform(get("/shop/mine").contextPath("/shop").header("X-User", "ann"))
                .andExpect(status().isOk())
                .andExpect(content().contentType("text/plain;charset=UTF-8"))
                .andExpect(content().string(startsWith("http://localhost/shop/mine: ")))
                .andExpect(header().string("Cache-Control", "no-cache"))
                .andReturn().getResponse().getHeader("ETag");
            mvc.perform(get("/shop/mine").contextPath("/shop").header("X-User", "ann").header("If-None-Match", etag))
                .andExpect(status().isNotModified()).andExpect(content().string(""));
            assertThatThrownBy(() -> PublishedFeedEndpoints.respond(
                ctx.getBean(VardeFeeds.class), "/mine", RequestEntity.get(URI.create("http://localhost/mine")).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("served at /mine");
        });
    }

    @Test
    void publicationBeanJoinsTransactionsAndItsRoutesCanBeFiltered() {
        app().withUserConfiguration(FilteredRoutes.class)
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                OrderEvents orderEvents = ctx.getBean(Config.class).orderEvents;
                MockMvc mvc = MockMvcBuilders.webAppContextSetup(ctx)
                    .defaultRequest(get("/").header("X-User", "ann")).build();
                TransactionTemplate tx = new TransactionTemplate(ctx.getBean(PlatformTransactionManager.class));
                tx.executeWithoutResult(status -> {
                    orderEvents.append("o-0", new OrderPaid("o-0", 1));
                    status.setRollbackOnly();
                });
                tx.executeWithoutResult(_status -> orderEvents.append("o-1", new OrderPaid("o-1", 1200)));

                String etag = mvc.perform(get("/feeds/orders"))
                    .andExpect(status().isOk())
                    .andExpect(content().contentType("text/plain;charset=UTF-8"))
                    .andExpect(content().string("http://localhost/feeds/orders: o-1=1200"))
                    .andExpect(header().string("Cache-Control", "no-cache"))
                    .andReturn().getResponse().getHeader("ETag");
                mvc.perform(get("/feeds/orders").header("If-None-Match", etag)).andExpect(status().isNotModified());
                mvc.perform(get("/shop/feeds/orders").contextPath("/shop"))
                    .andExpect(content().string("http://localhost/shop/feeds/orders: o-1=1200"));
                MockMvcBuilders.webAppContextSetup(ctx).build().perform(get("/feeds/orders")).andExpect(status().isForbidden());
                mvc.perform(get("/feeds/orders?before=x")).andExpect(status().isBadRequest());
                mvc.perform(post("/feeds/orders")).andExpect(status().isNotFound());
                mvc.perform(get("/feeds/other")).andExpect(status().isNotFound());

                List<String> sent = ctx.getBean(Config.class).sent;
                long deadline = System.nanoTime() + 10_000_000_000L;
                while (sent.isEmpty() && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertThat(sent).containsExactly("{\"orderId\":\"o-1\",\"cents\":1200}");
            });
    }

    @Configuration
    static class FilteredRoutes {
        @Bean
        RouterFunction<ServerResponse> feedRoutes(VardeFeeds feeds) {
            return PublishedFeedEndpoints.routes(feeds).filter((request, next) ->
                request.headers().firstHeader("X-User") != null
                    ? next.handle(request) : ServerResponse.status(HttpStatus.FORBIDDEN).build());
        }
    }

    @RestController
    static class OrdersController {
        private final VardeFeeds feeds;

        OrdersController(VardeFeeds feeds) {
            this.feeds = feeds;
        }

        @GetMapping("/mine")
        ResponseEntity<byte[]> orders(RequestEntity<?> request) {
            return request.getHeaders().getFirst("X-User") != null
                ? PublishedFeedEndpoints.respond(feeds, "/feeds/orders", request)
                : ResponseEntity.status(HttpStatus.FORBIDDEN).build();
        }
    }

    @Configuration
    @EnableWebMvc
    static class Config {

        final List<String> sent = new CopyOnWriteArrayList<>();
        @Autowired
        OrderEvents orderEvents;

        @Bean(destroyMethod = "")
        DataSource dataSource() {
            return dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        FeedPublication<OrderPaid> orders() {
            return FeedPublication.of(OrderEvents.class, out -> out
                .to("list", events -> events.forEach(e -> sent.add(new String(e.encoded(), StandardCharsets.UTF_8))))
                .serve("/feeds/orders", new Lines()));
        }
    }

    static final class Lines implements FeedFormat<OrderPaid> {
        @Override
        public String contentType() {
            return "text/plain;charset=UTF-8";
        }

        @Override
        public byte[] render(FeedPage<OrderPaid> page) {
            return (page.address() + ": " + page.events().stream().map(FeedEvent::value)
                .map(o -> o.orderId() + "=" + o.cents()).collect(Collectors.joining("\n"))).getBytes(StandardCharsets.UTF_8);
        }
    }
}
