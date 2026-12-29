package io.github.khopland.varde.engine;

import io.github.khopland.varde.Insertion;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/** For Varde's own modules: queues tasks whose payload is encoded already, on the caller's connection. */
public final class EncodedPusher {

    /** In {@code system_meta}: the time in its schedule that a task is for. */
    static final String SCHEDULED_FOR = "scheduled_for";

    private final Db db;
    private final TopicStore topics;
    private final TaskStore tasks;

    public EncodedPusher(Supplier<Duration> clockOffset) {
        this.db = new Db(clockOffset);
        this.topics = new TopicStore(db, false);
        this.tasks = new TaskStore(db);
    }

    /** The database clock, moved by the test clock's offset. */
    public Instant now(Connection conn) throws SQLException {
        return db.now(conn);
    }

    /** Pushes the task of a schedule for the time {@code scheduledFor}, with {@link Insertion#COALESCE}. */
    public void coalesce(
        Connection conn, String topic, String identifier, String contentType, byte @Nullable [] payload,
        @Nullable String headersJson, Instant scheduledFor
    ) throws SQLException {
        tasks.push(conn, topics.idOf(conn, topic, null), List.of(new EncodedPush(identifier, contentType, payload, headersJson,
            HeadersJson.encode(Map.of(SCHEDULED_FOR, scheduledFor.toString())), Insertion.COALESCE, (short) 0, null, null, null, null, null, null, null, null, false, null, null, false)), true,
            new ArrayList<>());
    }
}
