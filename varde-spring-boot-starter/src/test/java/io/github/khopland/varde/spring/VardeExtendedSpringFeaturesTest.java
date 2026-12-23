package io.github.khopland.varde.spring;

import java.time.Duration;
import java.time.Instant;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Tests for {@link VardeDataSource} / {@code varde.data-source} selection, start-paused properties,
 * extended {@link VardeAdminController} endpoints, and {@link VardeFeedAdminController}.
 */
class VardeExtendedSpringFeaturesTest {

    private static final String ITEMS = "spring-ext-items";
    private static final String ADMIN_ITEMS = "spring-ext-admin-items";

    private abstract static class SuccessHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.concurrency(1);
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @VardeName(ITEMS)
    static final class ItemsHandler extends SuccessHandler {}

    @VardeName(ADMIN_ITEMS)
    static final class AdminItemsHandler extends SuccessHandler {}

    @VardeName("spring-ext-feed-out")
    static final class FeedOutHandler extends SuccessHandler {}

    @VardeName("sample-feed")
    static final class SampleFeed implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return new CursorSource<String, Long>() {
                private final List<String> items = List.of("e1", "e2", "e3");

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
                    int start = Math.min(cursor.intValue(), items.size());
                    int end = Math.min(start + max, items.size());
                    return new Page<>(items.subList(start, end), (long) end, end < items.size());
                }
            };
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofSeconds(30));
        }

        @Override
        public String dedupKey(String entry) {
            return entry;
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(FeedOutHandler.class, entry, entry);
        }
    }

    private static EmbeddedPostgres pg;
    private static HikariDataSource primaryDs;
    private static HikariDataSource secondaryDs;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        primaryDs = pool(pg.getJdbcUrl("postgres", "postgres"));
        try (var conn = primaryDs.getConnection(); var st = conn.createStatement()) {
            st.execute("CREATE DATABASE varde_alt");
        }
        secondaryDs = pool(pg.getJdbcUrl("postgres", "varde_alt"));
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (secondaryDs != null) {
            secondaryDs.close();
        }
        if (primaryDs != null) {
            primaryDs.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    private static HikariDataSource pool(String url) {
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(url);
        cfg.setMaximumPoolSize(4);
        return new HikariDataSource(cfg);
    }

    @Test
    void resolvesQualifiedAndNamedDataSourcesWithoutPrimary() {
        // 1) @VardeDataSource chooses secondaryDs when two DataSources exist without @Primary
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeHeartbeatPoolAutoConfiguration.class,
                VardeAutoConfiguration.class
            ))
            .withUserConfiguration(MultiDataSourceConfig.class)
            .withPropertyValues(
                "varde.auto-start=true",
                "varde.dedicated-heartbeat-pool=false",
                "varde.start-new-topics-paused=true",
                "varde.topics.spring-ext-items.start-paused=false"
            )
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                Varde varde = ctx.getBean(Varde.class);
                // Topic override start-paused=false wins over global start-new-topics-paused=true
                VardeAdmin.TopicInfo info = varde.admin().cluster().topics().stream()
                    .filter(t -> t.name().equals(ITEMS))
                    .findFirst().orElseThrow();
                assertThat(info.paused()).isFalse();
            });

        // 2) varde.data-source property overrides @VardeDataSource and selects primaryDs
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeHeartbeatPoolAutoConfiguration.class,
                VardeAutoConfiguration.class
            ))
            .withUserConfiguration(MultiDataSourceConfig.class)
            .withPropertyValues(
                "varde.auto-start=true",
                "varde.dedicated-heartbeat-pool=false",
                "varde.data-source=appDataSource",
                "varde.start-new-topics-paused=true"
            )
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                Varde varde = ctx.getBean(Varde.class);
                VardeAdmin.TopicInfo info = varde.admin().cluster().topics().stream()
                    .filter(t -> t.name().equals(ITEMS))
                    .findFirst().orElseThrow();
                assertThat(info.paused()).isTrue();
            });
    }

    @Test
    void extendedTaskAndFeedAdminControllersWorkEndToEnd() {
        new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeFeedAutoConfiguration.class,
                VardeAutoConfiguration.class,
                VardeAdminAutoConfiguration.class
            ))
            .withUserConfiguration(AdminWithFeedConfig.class)
            .withPropertyValues(
                "varde.admin.enabled=true",
                "varde.feed.defaults.start-paused=true",
                "varde.processing.enabled=false"
            )
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(VardeAdminController.class);
                assertThat(ctx).hasSingleBean(VardeFeedAdminController.class);

                MockMvc mvc = MockMvcBuilders.standaloneSetup(
                    ctx.getBean(VardeAdminController.class),
                    ctx.getBean(VardeFeedAdminController.class)
                ).build();

                // 1) Pause with metadata
                mvc.perform(post("/varde/admin/topics/" + ADMIN_ITEMS + "/pause")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                            {"reason":"release freeze","pausedBy":"ci-bot"}
                            """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.paused").value(true));

                mvc.perform(get("/varde/admin/topics"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[?(@.name=='" + ADMIN_ITEMS + "')].pausedReason").value("release freeze"))
                    .andExpect(jsonPath("$[?(@.name=='" + ADMIN_ITEMS + "')].pausedBy").value("ci-bot"));

                // 2) Manual raw push (one suspended, one ready with headers)
                Instant beforePush = Instant.now().minusSeconds(1);
                mvc.perform(post("/varde/admin/topics/" + ADMIN_ITEMS + "/tasks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                            [
                              {"identifier":"m-1","contentType":"text","payload":"hello","headers":{"tenant":"north"},"suspended":true,"suspendReason":"hold"},
                              {"identifier":"m-2","contentType":"text","payload":"world","headers":{"tenant":"south"}}
                            ]
                            """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.taskIds.length()").value(2));

                // 3) Suspended listing, suspend by selector, resume suspended
                mvc.perform(get("/varde/admin/topics/" + ADMIN_ITEMS + "/suspended"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.length()").value(1))
                    .andExpect(jsonPath("$[0].identifier").value("m-1"));

                mvc.perform(post("/varde/admin/topics/" + ADMIN_ITEMS + "/suspend")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                            {"headers":{"tenant":"south"},"reason":"parked-south","limit":10}
                            """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.suspended").value(1));

                // 4) Query with headers & descending
                mvc.perform(post("/varde/admin/topics/" + ADMIN_ITEMS + "/query")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                            {"scope":"QUEUE","state":"SUSPENDED","headers":{"tenant":"north"},"limit":10,"descending":true}
                            """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.length()").value(1))
                    .andExpect(jsonPath("$[0].identifier").value("m-1"));

                // 5) Resolve task id
                mvc.perform(get("/varde/admin/resolve-task-id")
                        .param("timestamp", beforePush.toString())
                        .param("preceding", "false"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.taskId").isNumber());

                // 6) Resume suspended
                mvc.perform(post("/varde/admin/topics/" + ADMIN_ITEMS + "/suspended/resume")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                            {"limit":10}
                            """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.resumed").value(2));

                // 7) Rate limit optimistic locking (200 then 409 Conflict)
                mvc.perform(put("/varde/admin/rate-limits/" + ADMIN_ITEMS)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                            {"permits":25,"per":"PT1S","burst":50,"updatedBy":"alice","expectedRevision":0}
                            """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.revision").value(1))
                    .andExpect(jsonPath("$.updatedBy").value("alice"));

                mvc.perform(put("/varde/admin/rate-limits/" + ADMIN_ITEMS)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                            {"permits":10,"per":"PT1S","updatedBy":"bob","expectedRevision":0}
                            """))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.error").isNotEmpty());

                mvc.perform(delete("/varde/admin/rate-limits/" + ADMIN_ITEMS)
                        .param("expectedRevision", "1"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cleared").value(true));

                // 8) Feed admin controller endpoints
                mvc.perform(get("/varde/admin/feeds"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[0].feed").value("sample-feed"))
                    .andExpect(jsonPath("$[0].paused").value(true));

                mvc.perform(post("/varde/admin/feeds/sample-feed/pause")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                            {"reason":"backfill","pausedBy":"ops"}
                            """))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.paused").value(true));

                mvc.perform(get("/varde/admin/feeds/sample-feed"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.pausedReason").value("backfill"))
                    .andExpect(jsonPath("$.pausedBy").value("ops"));

                mvc.perform(get("/varde/admin/feeds/sample-feed/partitions/default/peek")
                        .param("from", "beginning")
                        .param("limit", "2"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.entries.length()").value(2))
                    .andExpect(jsonPath("$.nextCursor").value("2"));

                mvc.perform(post("/varde/admin/feeds/sample-feed/resume"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.resumed").value(true));

                mvc.perform(post("/varde/admin/feeds/sample-feed/complete"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.completed").value(true));

                mvc.perform(post("/varde/admin/feeds/sample-feed/dedup/clear"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.cleared").value(0));

                mvc.perform(post("/varde/admin/feeds/sample-feed/reset"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.reset").value(true));
            });
    }

    @Configuration(proxyBeanMethods = false)
    static class MultiDataSourceConfig {
        @Bean(name = "appDataSource", destroyMethod = "")
        DataSource appDataSource() {
            return primaryDs;
        }

        @Bean(name = "vardeDedicatedDataSource", destroyMethod = "")
        @VardeDataSource
        DataSource vardeDedicatedDataSource() {
            return secondaryDs;
        }

        @Bean
        ItemsHandler itemsHandler() {
            return new ItemsHandler();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class AdminWithFeedConfig {
        @Bean(destroyMethod = "")
        DataSource dataSource() {
            return primaryDs;
        }

        @Bean
        SampleFeed sampleFeed() {
            return new SampleFeed();
        }

        @Bean
        AdminItemsHandler adminItemsHandler() {
            return new AdminItemsHandler();
        }

        @Bean
        FeedOutHandler feedOutHandler() {
            return new FeedOutHandler();
        }
    }
}
