package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.engine.Db;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Old deduplication keys go away, but not one that a page has just seen again. */
@Timeout(60)
final class FeedKeyCleanupTest {

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing()
        .configure(b -> b.configure(VardeFeeds.builder().autoStart(false).build()));

    @Test
    void aKeySeenAgainWhileTheCleanupWaitsForItStays() throws Exception {
        String schema = ext.varde().schema();
        FeedStore store = new FeedStore(ext.dataSource(), SqlSchema.of(schema), new Db(() -> Duration.ZERO));
        try (Connection page = ext.dataSource().getConnection(); Connection other = ext.dataSource().getConnection();
                Statement st = other.createStatement()) {
            st.execute("INSERT INTO " + schema + ".feed (feed_name, partition_name) VALUES ('f', ''), ('f', 'p')");
            FeedRow row = Objects.requireNonNull(store.row("f", "p"));
            st.execute("INSERT INTO " + schema + ".feed_seen_key (scope, seen_at, dedup_key) SELECT " + row.id()
                + ", now() - interval '10 days', k FROM unnest(ARRAY['gone', 'seen again']) k");

            page.setAutoCommit(false);
            assertThat(store.claimKeys(page, row, List.of("seen again"), Duration.ofDays(1))).isEmpty();
            CompletableFuture<Void> cleanup = CompletableFuture.runAsync(() -> store.pruneKeys(row, "", Duration.ofDays(5)));
            while (count(st, "pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()") == 0) {
                assertThat(cleanup).isNotDone();
                Thread.onSpinWait();
            }
            page.commit();
            cleanup.get(30, TimeUnit.SECONDS);

            assertThat(count(st, schema + ".feed_seen_key WHERE dedup_key = 'seen again'")).isOne();
            assertThat(count(st, schema + ".feed_seen_key")).isOne();
        }
    }

    private static long count(Statement st, String rows) throws SQLException {
        try (ResultSet rs = st.executeQuery("SELECT count(*) FROM " + rows)) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }
}
