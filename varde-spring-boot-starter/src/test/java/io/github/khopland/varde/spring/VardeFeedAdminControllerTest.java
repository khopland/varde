package io.github.khopland.varde.spring;

import java.time.Duration;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.UnknownFeedException;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** {@link VardeFeedAdminController} answers like the other admin controllers: 404 for an unknown feed, 409 when stopped. */
class VardeFeedAdminControllerTest {

    @VardeName("feed-admin-out")
    static final class OutHandler implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @VardeName("orders")
    static final class OrdersFeed implements FeedHandler<String> {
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
                    return Page.empty(cursor);
                }
            };
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(OutHandler.class, entry, entry);
        }
    }

    private final VardeFeeds feeds = VardeFeeds.of(new OrdersFeed());

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(feeds).handler(new OutHandler()));

    private MockMvc mvc(VardeFeeds feeds, Duration queryTimeout) {
        return MockMvcBuilders.standaloneSetup(new VardeFeedAdminController(feeds, queryTimeout)).build();
    }

    @Test
    void anUnknownFeedIsNotFound() throws Exception {
        MockMvc mvc = mvc(feeds, Duration.ofSeconds(10));

        mvc.perform(get("/varde/admin/feeds/orders")).andExpect(status().isOk());
        mvc.perform(get("/varde/admin/feeds/nope"))
            .andExpect(status().isNotFound())
            .andExpect(jsonPath("$.error").value("Unknown feed: 'nope'"));
        mvc.perform(post("/varde/admin/feeds/nope/pause")).andExpect(status().isNotFound());
        mvc.perform(get("/varde/admin/feeds/orders/history").param("limit", "0")).andExpect(status().isBadRequest());
        assertThatThrownBy(() -> feeds.admin().feedStatus("nope"))
            .isInstanceOf(UnknownFeedException.class)
            .isInstanceOf(IllegalArgumentException.class)
            .satisfies(e -> assertThat(((UnknownFeedException) e).feedName()).isEqualTo("nope"));
    }

    @Test
    void feedsThatAreNotRunningAreAConflict() throws Exception {
        VardeFeeds stopped = VardeFeeds.of(new OrdersFeed());

        mvc(stopped, Duration.ZERO).perform(get("/varde/admin/feeds/orders/partitions"))
            .andExpect(status().isConflict())
            .andExpect(jsonPath("$.error").exists());
    }
}
