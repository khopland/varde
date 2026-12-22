package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.Db;
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.ExtensionJdbc.SqlWork;
import io.github.khopland.varde.engine.QueryTimeouts;
import io.github.khopland.varde.engine.Sql;
import io.github.khopland.varde.engine.SqlSchema;

import org.jspecify.annotations.Nullable;

/** The feed tables. Methods that take a connection run in its transaction, the others in one of their own. */
final class FeedStore {

    /** How many events or keys one statement deletes or goes through. */
    static final int BATCH = 5_000;
    private static final int MIN_NUMBERED = 1_000;
    /** Gives all events that have no position yet one. */
    static final int NUMBER_ALL = Integer.MAX_VALUE;

    private static final Sql ROWS = sql("rows", "which", "p.feed_name = ANY(:feeds::text[])");
    private static final Sql ROW = sql("rows", "which",
        "p.feed_name = :feed::text AND p.partition_name = :partition::text");
    private static final String MOVE = """
        UPDATE
        SET cursor_value = EXCLUDED.cursor_value, lower_cursor = EXCLUDED.lower_cursor, upper_cursor = EXCLUDED.upper_cursor,
            scanned = EXCLUDED.scanned, completed_at = NULL, version = p.version + 1""";
    private static final Sql SEEK = sql("put", "conflict", MOVE);
    private static final Sql CREATE = sql("put", "conflict",
        MOVE + " WHERE p.cursor_value IS NULL AND EXCLUDED.cursor_value IS NOT NULL");
    private static final Sql ADVANCE = sql("advance");
    private static final Sql IDLE = sql("idle");
    private static final Sql FAIL = sql("fail");
    private static final Sql PAUSE = sql("pause");
    private static final Sql COMPLETE = sql("complete");
    private static final Sql SKIP = sql("skip");
    private static final Sql INJECTED = sql("injected");
    private static final Sql NOTE = sql("note");
    private static final Sql HISTORY = sql("history");
    private static final Sql PRUNE_REPLAYS = sql("prune_replays");
    private static final Sql CLAIM_KEYS = sql("claim_keys");
    private static final Sql CLEAR_KEYS = sql("clear_keys");
    private static final Sql END_RUN = sql("end_run");
    private static final Sql PRUNE_KEYS = sql("prune_keys");
    private static final Sql RESET = sql("reset");
    private static final Sql EVENT_APPEND = sql("event_append");
    private static final Sql EVENT_APPEND_ALL = sql("event_append_all");
    private static final Sql EVENT_LOCK = sql("event_lock");
    private static final Sql EVENT_NUMBER = sql("event_number");
    private static final Sql EVENTS_FORWARD = sql("events", "order", "ASC");
    private static final Sql EVENTS_BACKWARD = sql("events", "order", "DESC");
    private static final Sql EVENT_AT = sql("event_at");
    private static final Sql EVENTS_BEHIND = sql("events_behind");
    private static final Sql EVENT_TRIM = sql("event_trim");

    private final DataSource unwrapped;
    private final DataSource dataSource;
    private final SqlSchema schema;
    private final Db db;

    FeedStore(DataSource dataSource, SqlSchema schema, Db db) {
        this.unwrapped = dataSource;
        this.dataSource = schema.wrap(dataSource);
        this.schema = schema;
        this.db = db;
    }

    private static Sql sql(String name, String... slots) {
        return Sql.load(FeedStore.class, name, slots);
    }

    /** This store, whose statements fail once they have run for {@code timeout}, rounded up to seconds. */
    FeedStore withQueryTimeout(Duration timeout) {
        return new FeedStore(QueryTimeouts.wrap(unwrapped, timeout), schema, db);
    }

    /** Runs {@code work}, in which the statements of one {@link Db#run} are one transaction. */
    private <R extends @Nullable Object> R auto(String failure, SqlWork<R> work) {
        return ExtensionJdbc.inAutoCommit(dataSource, "Failed to " + failure, work);
    }

    private int update(String failure, Db.Call... calls) {
        return auto(failure, conn -> {
            try (Db.Results results = db.run(conn, List.of(calls))) {
                return results.count();
            }
        });
    }

    Instant now() {
        return auto("read the database clock", db::now);
    }

    // -------------------------------------------------------------------------
    // Feeds, partitions and replays
    // -------------------------------------------------------------------------

    /** A row to create or move; {@code pause} is why a new one starts paused. */
    record Start(
        String feed,
        String partition,
        @Nullable String cursor,
        @Nullable String lower,
        @Nullable String upper,
        boolean scanned,
        @Nullable String replayOf,
        @Nullable String pause
    ) {
        static Start feed(String feed, boolean paused) {
            return new Start(feed, "", null, null, null, false, null, paused ? "Started paused" : null);
        }
    }

    private Db.Call put(Sql sql, List<Start> rows) {
        return db.sql(sql).column("feeds", rows, Start::feed).column("partitions", rows, Start::partition)
            .column("cursors", rows, Start::cursor).column("lowers", rows, Start::lower).column("uppers", rows, Start::upper)
            .column("scanned", rows, Start::scanned).column("replays", rows, Start::replayOf)
            .column("pauses", rows, Start::pause);
    }

    /** Creates the rows that are missing. */
    void create(List<Start> rows) {
        if (!rows.isEmpty()) {
            update("register " + rows, put(CREATE, rows));
        }
    }

    /** Creates a replay in {@code conn}'s transaction, which also pushes its first poll. */
    void createReplay(Connection conn, Start replay) throws SQLException {
        db.run(schema.wrap(conn), List.of(put(CREATE, List.of(replay)), note(replay.feed(), replay.replayOf(), "REPLAY_START",
            replay.partition().substring(VardeFeeds.REPLAY_LANE_PREFIX.length())
                + " [" + replay.cursor() + " .. " + replay.upper() + "]"))).close();
    }

    /** Of each feed its own row first, then its partitions and replays. */
    List<FeedRow> rows(List<String> feeds) {
        return auto("read feeds " + feeds, conn -> db.sql(ROWS).set("feeds", feeds).list(conn, FeedRow::of));
    }

    @Nullable FeedRow row(String feed, String partition) {
        return this.<@Nullable FeedRow>auto("read " + feed + "/" + partition,
            conn -> db.sql(ROW).set("feed", feed).set("partition", partition).one(conn, FeedRow::of));
    }

    /**
     * Moves partitions, as {@code action} in the history of {@code partition}, or of the feed if null. That ends a run.
     *
     * @param forget the lasting deduplication keys too
     */
    void seek(String feed, @Nullable String partition, List<Start> to, boolean forget, String action, String detail) {
        update("seek " + feed, put(SEEK, to), clear(feed, partition, forget), note(feed, partition, action, detail));
    }

    void pause(String feed, @Nullable String partition, boolean paused, @Nullable String reason, @Nullable String by) {
        String detail = reason != null && by != null ? by + ": " + reason : reason != null ? reason : by;
        update((paused ? "pause " : "resume ") + feed,
            db.sql(PAUSE).set("feed", feed).set("partition", Objects.requireNonNullElse(partition, "")).set("paused", paused)
                .set("reason", paused ? reason : null).set("by", paused ? by : null),
            note(feed, partition, paused ? "PAUSE" : "RESUME", paused ? detail : null));
    }

    /** Ends a partition, a replay or, if null, all partitions of the feed. False if there was none to end. */
    boolean complete(String feed, @Nullable String partition, String action, @Nullable String detail) {
        boolean ended = update("complete " + feed,
            db.sql(COMPLETE).set("feed", feed).set("partition", Objects.requireNonNullElse(partition, ""))) > 0;
        if (ended) {
            update("complete " + feed, note(feed,
                partition != null && partition.startsWith(VardeFeeds.REPLAY_LANE_PREFIX) ? null : partition, action, detail));
        }
        return ended;
    }

    private Db.Call note(String feed, @Nullable String partition, String action, @Nullable String detail) {
        return db.sql(NOTE).set("feed", feed).set("partition", partition).set("action", action).set("detail", detail);
    }

    List<FeedHistoryEntry> history(String feed, int limit) {
        return auto("read the history of " + feed, conn -> db.sql(HISTORY).set("feed", feed).set("limit", limit).list(conn,
            rs -> new FeedHistoryEntry(rs.getLong("id"), feed, rs.getString("partition_name"), rs.getString("action"),
                rs.getString("detail"), Db.time(rs, "occurred_at"))));
    }

    // -------------------------------------------------------------------------
    // Polls
    // -------------------------------------------------------------------------

    /**
     * Moves {@code row} to where {@code step} leaves it, or returns null if it changed or was paused in the meantime.
     *
     * @param conn    a transaction, or null for one of its own
     * @param healthy whether the page was handled to its end
     * @param durable whether the transaction may not be lost in a crash
     */
    @Nullable FeedRow advance(
        @Nullable Connection conn, FeedRow row, FeedStep<?> step, int ingested, int rejected, boolean healthy, boolean durable
    ) throws SQLException {
        List<Db.Call> calls = new ArrayList<>(3);
        calls.add(db.sql(ADVANCE).set("id", row.id()).set("version", row.version())
            .set("cursor", step.cursor()).set("lower", step.lower()).set("upper", step.upper())
            .set("scanned", step.scanned()).set("completed", step.completed())
            .set("ingested", ingested).set("rejected", rejected).set("healthy", healthy));
        if (!durable) {
            calls.add(db.asyncCommit());
        }
        if (step.runEnded()) {
            calls.add(db.sql(END_RUN).set("id", row.id()));
        }
        SqlWork<@Nullable FeedRow> work = c -> {
            try (Db.Results results = db.run(c, calls)) {
                List<FeedRow> moved = results.list(FeedRow::of);
                return moved.isEmpty() ? null : moved.getFirst();
            }
        };
        return conn != null ? work.run(schema.wrap(conn))
            : this.<@Nullable FeedRow>auto("advance " + row.feed() + "/" + row.partition(), work);
    }

    /** Notes that a poll found nothing. */
    void idle(FeedRow row) {
        update("record a poll of " + row.feed(), db.sql(IDLE).set("id", row.id()).set("version", row.version()));
    }

    /** Counts a failed poll, and returns how many failed in a row. */
    int fail(FeedRow row, String error) {
        return Objects.requireNonNullElse(this.<@Nullable Integer>auto("record a failure of " + row.feed(), conn ->
            db.sql(FAIL).set("id", row.id()).set("error", error).one(conn, rs -> rs.getInt(1))), 1);
    }

    /** Lets {@code count} more failing entries of the feed be rejected. */
    void allowSkips(String feed, int count) {
        update("allow failing entries of " + feed + " to be skipped", db.sql(SKIP).set("feed", feed).set("count", count),
            note(feed, null, "SKIP_FAILING", Integer.toString(count)));
    }

    /**
     * Spends allowed skips on these failures. False if they were spent elsewhere in the meantime. This locks the feed's
     * row, so it is left to the end of the transaction, after the handler, which may operate the feed itself.
     */
    boolean takeSkips(Connection conn, FeedRow row, List<String> failures) throws SQLException {
        try (Db.Results results = db.run(schema.wrap(conn), List.of(
                db.sql(SKIP).set("feed", row.feed()).set("count", -failures.size()),
                note(row.feed(), row.reads(), "SKIPPED_FAILING", String.join("\n", failures))))) {
            return results.count() > 0;
        }
    }

    void injected(Connection conn, FeedRow row, int count) throws SQLException {
        db.run(schema.wrap(conn), List.of(db.sql(INJECTED).set("id", row.id()).set("count", count),
            note(row.feed(), row.partition(), "INJECT", Integer.toString(count)))).close();
    }

    // -------------------------------------------------------------------------
    // Deduplication keys
    // -------------------------------------------------------------------------

    /**
     * Claims keys of a partition and returns those that nobody claimed before.
     *
     * @param refresh how long after it was last seen a key is noted as seen again, or null for keys of this run only
     */
    Set<String> claimKeys(Connection conn, FeedRow row, Collection<String> keys, @Nullable Duration refresh) throws SQLException {
        return new HashSet<>(db.sql(CLAIM_KEYS).set("scope", refresh != null ? row.id() : -row.id()).set("keys", keys)
            .set("refresh_us", micros(refresh != null ? refresh : Duration.ofDays(36_500)))
            .list(schema.wrap(conn), rs -> rs.getString(1)));
    }

    /** Forgets the keys of the current run. */
    void endRun(FeedRow row) {
        update("forget the keys of a run of " + row.feed(), db.sql(END_RUN).set("id", row.id()));
    }

    /** Forgets the keys of the current run of a partition, or of all if null, and the lasting ones too if {@code all}. */
    int clearKeys(String feed, @Nullable String partition, boolean all) {
        return update("clear deduplication keys of " + feed, clear(feed, partition, all));
    }

    private Db.Call clear(String feed, @Nullable String partition, boolean all) {
        return db.sql(CLEAR_KEYS).set("feed", feed).set("partition", partition).set("all", all);
    }

    /**
     * Deletes keys of a partition last seen longer ago than {@code retention}, among the next {@value #BATCH} after
     * {@code after}. Returns where to go on, or null at the end.
     */
    @Nullable String pruneKeys(FeedRow row, String after, Duration retention) {
        return this.<@Nullable String>auto("delete old deduplication keys of " + row.feed(), conn ->
            db.sql(PRUNE_KEYS).set("scope", row.id()).set("after", after).set("limit", BATCH)
                .set("retention_us", micros(retention)).one(conn, rs -> rs.getString(1)));
    }

    void pruneReplays() {
        update("delete old replays", db.sql(PRUNE_REPLAYS));
    }

    private static long micros(Duration duration) {
        return duration.toNanos() / 1_000;
    }

    /** Test support: deletes everything. */
    void reset() {
        update("reset the feeds", db.sql(RESET));
    }

    // -------------------------------------------------------------------------
    // Events of published feeds
    // -------------------------------------------------------------------------

    /** An event as stored. */
    @SuppressWarnings("ArrayRecordComponent")
    record Event(long position, UUID id, @Nullable String key, String contentType, byte[] payload, Instant appendedAt,
                 Instant publishedAt) {}

    /** Events, with the state their log was in. */
    record Events(long trimmed, long last, Instant createdAt, List<Event> rows) {}

    /** Appends events in {@code conn}'s transaction, or in one of their own if it is null. */
    void append(@Nullable Connection conn, long log, String contentType, List<@Nullable String> keys, List<byte[]> payloads) {
        Db.Call call = (keys.size() == 1 ? db.sql(EVENT_APPEND).set("id", UUID.randomUUID().toString()).set("key", keys.getFirst()).set("payload", payloads.getFirst())
            : db.sql(EVENT_APPEND_ALL).column("keys", keys, key -> key).column("payloads", payloads, payload -> payload))
            .set("log", log).set("content_type", contentType);
        if (conn == null) {
            update("append to a published feed", call);
            return;
        }
        try {
            call.update(schema.wrap(conn));
        } catch (SQLException e) {
            throw new VardeException("Failed to append to a published feed", e);
        }
    }

    /**
     * Up to {@code limit} events in {@code (after, upto]}, oldest or newest first.
     *
     * @param number how many of the events that have no position yet to give one first, at least: as many as are to be read,
     *               0 for none, or {@link #NUMBER_ALL} to know the end
     */
    Events events(long log, long after, long upto, int limit, boolean newestFirst, int number) {
        List<Db.Call> calls = new ArrayList<>(3);
        if (number > 0) {
            calls.add(db.sql(EVENT_LOCK).set("log", log));
            calls.add(db.sql(EVENT_NUMBER).set("log", log).set("limit", number == NUMBER_ALL ? BATCH : Math.max(MIN_NUMBERED, number)));
        }
        calls.add(db.sql(newestFirst ? EVENTS_BACKWARD : EVENTS_FORWARD).set("log", log).set("after", Math.max(0, after))
            .set("upto", upto).set("limit", limit));
        return auto("read a published feed", conn -> {
            while (true) {
                try (Db.Results results = db.run(conn, calls)) {
                    boolean more = false;
                    if (number > 0) {
                        results.skip();
                        more = results.list(rs -> rs.getBoolean("more")).contains(true);
                    }
                    List<Event> rows = new ArrayList<>();
                    List<Events> state = results.list(rs -> {
                        long position = rs.getLong("position");
                        if (!rs.wasNull()) {
                            rows.add(new Event(position, rs.getObject("event_id", UUID.class), rs.getString("event_key"),
                                rs.getString("content_type"), rs.getBytes("payload"), Db.time(rs, "appended_at"),
                                Db.time(rs, "published_at")));
                        }
                        return new Events(rs.getLong("trimmed_position"), rs.getLong("last_position"),
                            Db.time(rs, "created_at"), rows);
                    });
                    if (state.isEmpty()) {
                        throw new VardeException("The published feed has no row in varde.feed");
                    }
                    if (!more || number != NUMBER_ALL) {
                        return state.getFirst();
                    }
                }
            }
        });
    }

    /** The position before the first event published at or after {@code time}, or the last position. */
    long positionAt(long log, Instant time) {
        return number(db.sql(EVENT_AT).set("log", log).set("time", time));
    }

    /** How many events come after {@code position}, with those that have no position yet. */
    long eventsBehind(long log, long position) {
        return number(db.sql(EVENTS_BEHIND).set("log", log).set("position", position));
    }

    /** Deletes up to {@value #BATCH} events published longer ago than {@code retention}, and returns how many. */
    long trimEvents(long log, Duration retention) {
        return number(db.sql(EVENT_TRIM).set("log", log).set("limit", BATCH).set("retention_us", micros(retention)));
    }

    private long number(Db.Call call) {
        return auto("read a published feed", conn -> Objects.requireNonNullElse(call.one(conn, rs -> rs.getLong(1)), 0L));
    }
}
