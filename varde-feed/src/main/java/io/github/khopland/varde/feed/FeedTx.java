package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;

import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.ExtensionJdbc;

import org.jspecify.annotations.Nullable;

/** What handling a page writes, committed with the position. It has no connection until something needs one. */
final class FeedTx implements AutoCloseable {

    /** A point to go back to. */
    record Mark(Savepoint savepoint, int pushed) {}

    private record Target(String topic, Object payloadType) {}

    private final DataSource dataSource;
    private final Varde engine;
    private final @Nullable String replayId;
    private boolean durable;
    private final List<TaskDraft<?>> drafts = new ArrayList<>();
    private final List<Varde.Pusher> pushed = new ArrayList<>();
    private @Nullable Connection conn;
    private boolean autoCommit;

    /**
     * @param replayId marks the tasks as pushed by this replay
     * @param durable  whether the page cannot be read again. One that can may be lost in a crash, with the position after it
     */
    FeedTx(DataSource dataSource, Varde engine, @Nullable String replayId, boolean durable) {
        this.dataSource = dataSource;
        this.engine = engine;
        this.replayId = replayId;
        this.durable = durable;
    }

    boolean durable() {
        return durable;
    }

    /** The connection, for SQL of the handler, which commits as the application expects. */
    Connection forHandler() throws SQLException {
        durable = true;
        return connection();
    }

    void add(TaskDraft<?> draft) {
        drafts.add(draft);
    }

    /** The connection, or null while nothing has needed one. */
    @Nullable Connection opened() {
        return conn;
    }

    Connection connection() throws SQLException {
        Connection c = conn;
        if (c == null) {
            conn = c = dataSource.getConnection();
            autoCommit = c.getAutoCommit();
            c.setAutoCommit(false);
        }
        return c;
    }

    /** Pushes the tasks added since the last time, those of a topic together. */
    void push() throws SQLException {
        if (drafts.isEmpty()) {
            return;
        }
        Map<Target, List<TaskDraft<Object>>> byTopic = new LinkedHashMap<>();
        for (TaskDraft<?> draft : drafts) {
            byTopic.computeIfAbsent(new Target(draft.topicName(), draft.payloadType()), _ -> new ArrayList<>())
                .add(tagged(draft));
        }
        drafts.clear();
        Varde.Pusher pusher = engine.on(connection());
        byTopic.values().forEach(pusher::pushAll);
        pushed.add(pusher);
    }

    @SuppressWarnings("unchecked")
    private TaskDraft<Object> tagged(TaskDraft<?> draft) {
        TaskDraft<Object> typed = (TaskDraft<Object>) draft;
        if (replayId == null) {
            return typed;
        }
        TaskDraft.Builder<Object> tagged = typed.toBuilder().header(VardeFeeds.REPLAY_HEADER, replayId);
        return (draft.dedupKey() != null ? tagged.dedupKey(replayId + ":" + draft.dedupKey()) : tagged).build();
    }

    Mark mark() throws SQLException {
        return new Mark(connection().setSavepoint(), pushed.size());
    }

    void undo(Mark mark) throws SQLException {
        connection().rollback(mark.savepoint());
        drafts.clear();
        pushed.subList(mark.pushed(), pushed.size()).clear();
    }

    /** Commits, then wakes the workers for what was pushed. */
    void commit() throws SQLException {
        if (conn != null) {
            conn.commit();
            pushed.forEach(Varde.Pusher::afterCommit);
        }
    }

    /** Rolls back what was not committed. */
    @Override
    public void close() throws SQLException {
        try (Connection c = conn) {
            if (c != null && !c.isClosed()) {
                try {
                    c.rollback();
                } finally {
                    ExtensionJdbc.restoreAutoCommit(c, autoCommit);
                }
            }
        }
    }
}
