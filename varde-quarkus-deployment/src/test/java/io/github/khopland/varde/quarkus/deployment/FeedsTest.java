package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.await;
import static io.github.khopland.varde.quarkus.deployment.TestApp.get;
import static io.github.khopland.varde.quarkus.deployment.TestApp.send;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.FeedFormat;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedPage;
import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.PublishedFeed;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.quarkus.PublishedFeedResponses;
import io.github.khopland.varde.quarkus.PublishedFeedRoutes;
import io.github.khopland.varde.quarkus.VardeTask;

import io.quarkus.test.QuarkusExtensionTest;
import io.vertx.core.Vertx;
import io.vertx.ext.web.Router;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Feeds that are read, and feeds that are published. */
class FeedsTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.http.root-path", "/shop")
        .overrideRuntimeConfigKey("quarkus.varde.feed.defaults.dedup-retention", "10d")
        .overrideRuntimeConfigKey("quarkus.varde.feed.defaults.dedup-scope", "run")
        .overrideRuntimeConfigKey("quarkus.varde.feed.feeds.sample.poll-interval", "7s");

    static final List<String> SEEN = new CopyOnWriteArrayList<>();

    record OrderPaid(String orderId, long cents) {}

    interface OrderEvents extends PublishedFeed<OrderPaid> {}

    /** Nothing publishes it, and it is only a type. */
    interface UnusedEvents extends PublishedFeed<String> {}

    @VardeName("sample-target")
    interface SampleTarget extends TopicSpec<String> {}

    /** Has a client proxy, which overrides all its methods. */
    @ApplicationScoped
    static class SampleFeed implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return new CursorSource<String, Long>() {
                @Override
                public CursorCodec<Long> cursors() {
                    return CursorCodec.number();
                }

                @Override
                public Long beginning(String partition) {
                    return 0L;
                }

                @Override
                public Page<String, Long> read(String partition, Long cursor, int max) {
                    return cursor == 0L ? Page.last(List.of("a", "b"), 2L) : Page.empty(cursor);
                }
            };
        }

        @Override
        public void onEntry(String entry, FeedContext context) {
            context.push(SampleTarget.class, entry, entry);
        }
    }

    @ApplicationScoped
    static class Shop {
        @Inject
        OrderEvents events;

        @VardeTask(SampleTarget.class)
        void target(String entry) {
            SEEN.add("target " + entry);
        }

        @Transactional
        void paid(String id, boolean fail) {
            events.append(id, new OrderPaid(id, 1200));
            if (fail) {
                throw new IllegalStateException("rolled back");
            }
        }

        @Produces
        @Singleton
        FeedPublication<OrderPaid> orders() {
            return FeedPublication.of(OrderEvents.class)
                .to("list", events -> events.forEach(event -> SEEN.add(new String(event.encoded(), StandardCharsets.UTF_8))))
                .serve("/feeds/orders", new Lines());
        }

        void routes(@Observes Router router, VardeFeeds feeds) {
            Router checked = Router.router(vertx);
            checked.route().handler(request -> {
                if (request.request().getHeader("X-User") == null) {
                    request.response().setStatusCode(403).end();
                } else {
                    request.next();
                }
            });
            PublishedFeedRoutes.mount(checked, feeds);
            router.route("/feeds/*").subRouter(checked);
        }

        @Inject
        Vertx vertx;
    }

    @Path("/mine")
    public static class Mine {
        @Inject
        VardeFeeds feeds;

        @GET
        public Response mine(@Context UriInfo uri, @Context HttpHeaders headers) {
            return PublishedFeedResponses.respond(feeds, "/feeds/orders", uri, headers);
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
                .map(order -> order.orderId() + "=" + order.cents()).collect(Collectors.joining("\n"))).getBytes(StandardCharsets.UTF_8);
        }
    }

    @Inject
    VardeFeeds feeds;
    @Inject
    Shop shop;

    @Test
    void aFeedIsReadWithOptionsFromTheConfiguration() {
        await(SEEN, () -> SEEN.containsAll(List.of("target a", "target b")));
        var options = feeds.feeds().stream().filter(feed -> feed.name().equals("sample")).findFirst().orElseThrow().options();
        assertThat(options.dedupRetention()).isEqualTo(Duration.ofDays(10));
        assertThat(options.pollInterval()).isEqualTo(Duration.ofSeconds(7));
    }

    @Test
    void anEventCommitsWithItsTransactionAndIsServedAndSent() throws Exception {
        assertThatThrownBy(() -> shop.paid("o-0", true)).hasMessage("rolled back");
        shop.paid("o-1", false);

        assertThat(get("/feeds/orders").statusCode()).isEqualTo(403);
        HttpResponse<String> orders = get("/feeds/orders", "X-User", "ann");
        assertThat(orders.statusCode()).isEqualTo(200);
        assertThat(orders.body()).startsWith("http://localhost:").endsWith("/shop/feeds/orders: o-1=1200");
        assertThat(orders.headers().firstValue("Content-Type")).hasValue("text/plain;charset=UTF-8");
        assertThat(orders.headers().firstValue("Cache-Control")).hasValue("no-cache");
        String etag = orders.headers().firstValue("ETag").orElseThrow();
        assertThat(get("/feeds/orders", "X-User", "ann", "If-None-Match", etag).statusCode()).isEqualTo(304);
        assertThat(get("/feeds/orders?before=x", "X-User", "ann").statusCode()).isEqualTo(400);
        assertThat(get("/feeds/other", "X-User", "ann").statusCode()).isEqualTo(404);
        assertThat(send("POST", "/feeds/orders", "", "X-User", "ann").statusCode()).isIn(404, 405);
        HttpResponse<String> head = send("HEAD", "/feeds/orders", null, "X-User", "ann");
        assertThat(head.statusCode()).isEqualTo(200);
        assertThat(head.body()).isEmpty();

        HttpResponse<String> mine = get("/mine");
        assertThat(mine.body()).endsWith("/shop/mine: o-1=1200");
        assertThat(get("/mine", "If-None-Match", mine.headers().firstValue("ETag").orElseThrow()).statusCode()).isEqualTo(304);

        await(SEEN, () -> SEEN.contains("{\"orderId\":\"o-1\",\"cents\":1200}"));
    }
}
