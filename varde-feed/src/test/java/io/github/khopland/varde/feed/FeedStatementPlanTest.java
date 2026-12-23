package io.github.khopland.varde.feed;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.IntStream;
import javax.sql.DataSource;

import io.github.khopland.varde.engine.Db;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.junit.VardeExtension;

import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

/** What the feeds' statements read with many feeds, keys and events: never all of them, also when the planner believes there are none. */
final class FeedStatementPlanTest {

    /** What the planner believes about the tables. */
    enum Statistics {
        FRESH,
        /** From before there were feeds. */
        OLD,
        /**
         * From a vacuum that found only removed events and keys, but had to leave them because of a transaction that is still
         * open. The feeds themselves are not removed.
         */
        ALL_DEAD
    }

    private static final int PAGE = 100;
    private static final String FEED = "f1";

    @FunctionalInterface
    private interface Work {
        void run(Connection conn) throws SQLException;
    }

    /** @param pages the most pages, of tables and indexes, that the statement may read */
    private record Hot(int pages, Work work) {}

    private record Cost(long scans, long pages) {}

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing()
        .configure(b -> b.configure(VardeFeeds.builder().autoStart(false).build()));

    @ParameterizedTest
    @EnumSource
    void statementsReadFewPages(Statistics statistics) throws Exception {
        String schema = ext.varde().schema();
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            FeedStore store = new FeedStore(only(conn), SqlSchema.of(schema), new Db(() -> Duration.ZERO));
            for (String table : List.of("feed", "feed_seen_key", "feed_event")) {
                st.execute("ALTER TABLE " + schema + "." + table + " SET (autovacuum_enabled = false)");
            }
            st.execute("ANALYZE");
            st.execute("INSERT INTO " + schema + ".feed (feed_name, partition_name, cursor_value) SELECT 'f' || f, CASE WHEN p > 0 THEN 'p' || p"
                + " ELSE '' END, CASE WHEN p > 0 THEN '0' END FROM generate_series(1, 200) f, generate_series(0, 50) p");
            FeedRow row = Objects.requireNonNull(store.row(FEED, "p1"));
            long log = Objects.requireNonNull(store.row(FEED, "")).id();
            st.execute("INSERT INTO " + schema + ".feed_seen_key (scope, seen_at, dedup_key) SELECT s, now() - interval '1 day' * (i % 100), 'k' || i"
                + " FROM unnest(ARRAY[" + row.id() + ", " + (row.id() + 1) + "]) s, generate_series(1, 100000) i");
            st.execute("INSERT INTO " + schema + ".feed_event (log, position, event_id, appended_at, published_at, content_type, payload)"
                + " SELECT " + log + ", i, gen_random_uuid(), now(), now() - interval '1 second' * (100000 - i), 'text', '\\x00' FROM generate_series(1, 100000) i");
            st.execute("UPDATE " + schema + ".feed SET last_position = 100000, last_published_at = now() WHERE id = " + log);
            store.append(null, log, "text", IntStream.range(0, PAGE).mapToObj(i -> "k" + i).toList(),
                IntStream.range(0, PAGE).mapToObj(_ -> new byte[1]).toList());
            if (statistics == Statistics.FRESH) {
                st.execute("ANALYZE");
            } else if (statistics == Statistics.ALL_DEAD) {
                st.execute("UPDATE pg_class SET reltuples = 0, relpages = pg_relation_size(oid) / 8192 WHERE relname LIKE 'feed\\_%' AND relname NOT IN ('feed_pkey', 'feed_name_uq')");
            }
            SoftAssertions soft = new SoftAssertions();
            statements(store, row, log).forEach((name, hot) -> {
                try {
                    Cost before = counts(st, schema);
                    hot.work.run(conn);
                    Cost after = counts(st, schema);
                    soft.assertThat(after.scans - before.scans).as("%s scans a table", name).isZero();
                    soft.assertThat(after.pages - before.pages).as("pages that %s reads", name).isLessThanOrEqualTo(hot.pages);
                } catch (SQLException e) {
                    soft.fail(name, e);
                }
            });
            soft.assertAll();
        }
    }

    private static Map<String, Hot> statements(FeedStore store, FeedRow row, long log) {
        FeedStep<String> step = new FeedStep<>(List.of("e"), "1", null, null, false, false, true, false, false, true);
        List<String> keys = IntStream.range(0, PAGE).mapToObj(i -> "k" + i * 7).toList();
        Map<String, Hot> hot = new LinkedHashMap<>();
        hot.put("read a partition", new Hot(10, _ -> store.row(FEED, "p1")));
        hot.put("claim keys", new Hot(1_400, conn -> store.claimKeys(conn, row, keys, Duration.ofDays(1))));
        hot.put("move on", new Hot(40, _ -> assertThat(store.advance(null, row, step, 1, 0, true, false)).isNotNull()));
        hot.put("forget the keys of a run", new Hot(10, _ -> store.endRun(row)));
        hot.put("go through old keys", new Hot(7_000, _ -> assertThat(store.pruneKeys(row, "", Duration.ofDays(50))).isNotNull()));
        hot.put("append an event", new Hot(12, _ -> store.append(null, log, "text", List.of("k"), List.of(new byte[1]))));
        hot.put("append events", new Hot(550, _ -> store.append(null, log, "text", keys, keys.stream().map(_ -> new byte[1]).toList())));
        hot.put("read events", new Hot(15, _ -> assertThat(store.events(log, 50_000, Long.MAX_VALUE, PAGE, false, 0).rows()).hasSize(PAGE)));
        hot.put("read events backward", new Hot(15, _ -> assertThat(store.events(log, 0, 50_000, PAGE, true, 0).rows()).hasSize(PAGE)));
        hot.put("number events", new Hot(3_000, _ -> assertThat(store.events(log, 100_000, Long.MAX_VALUE, PAGE, false, PAGE).rows()).hasSize(PAGE)));
        hot.put("find a time", new Hot(120, _ -> assertThat(store.positionAt(log, Instant.now().minusSeconds(50_000))).isPositive()));
        hot.put("delete old events", new Hot(15_000, _ -> assertThat(store.trimEvents(log, Duration.ofSeconds(90_000))).isPositive()));
        return hot;
    }

    /** Hands out {@code conn} only, and leaves it open. */
    private static DataSource only(Connection conn) {
        Connection open = proxy(Connection.class, conn);
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[] { DataSource.class }, (_, method, _) -> {
            if (method.getName().equals("getConnection")) {
                return open;
            }
            throw new UnsupportedOperationException(method.getName());
        });
    }

    private static <T> T proxy(Class<T> type, T target) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (_, method, args) -> {
            try {
                return method.getName().equals("close") ? null : method.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }));
    }

    private static Cost counts(Statement st, String schema) throws SQLException {
        st.execute("SELECT pg_stat_force_next_flush()");
        st.execute("SELECT pg_stat_clear_snapshot()");
        try (ResultSet rs = st.executeQuery("SELECT sum(t.seq_scan), sum(io.heap_blks_read + io.heap_blks_hit + io.idx_blks_read + io.idx_blks_hit)"
                + " FROM pg_stat_user_tables t JOIN pg_statio_user_tables io USING (relid)"
                + " WHERE t.schemaname = '" + schema + "' AND t.relname IN ('feed', 'feed_seen_key', 'feed_event')")) {
            assertThat(rs.next()).isTrue();
            return new Cost(rs.getLong(1), rs.getLong(2));
        }
    }
}
