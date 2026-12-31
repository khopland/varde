package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchInfo;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import org.jspecify.annotations.Nullable;

/** Rows of {@code varde.task_batch}. */
final class BatchStore {

    private static final Sql CREATE = Sql.load("batch/create");
    private static final Sql CREATE_IF_ABSENT = Sql.load("batch/create_if_absent");
    private static final Sql FIND_BY_KEY = Sql.load("batch/find_by_key");
    private static final Sql SEAL = Sql.load("batch/seal");
    private static final Sql CANCEL = Sql.load("batch/cancel");
    private static final Sql CANCEL_WAITING = Sql.load("batch/cancel_waiting");
    private static final Sql COMPLETE = Sql.load("batch/complete");
    private static final Sql LIST = Sql.load("batch/list");
    private static final Sql PRUNE = Sql.load("batch/prune");
    static final int CANCEL_LIMIT = 1_000;
    private static final int COMPLETE_LIMIT = 1_000;

    private final Db db;

    BatchStore(Db db) {
        this.db = db;
    }

    long create(Connection conn, String name, @Nullable Integer topicId, @Nullable EncodedPush onComplete) throws SQLException {
        return db.sql(CREATE).set("name", name).set("topic", topicId)
            .set("identifier", onComplete != null ? onComplete.identifier() : null)
            .set("content_type", onComplete != null ? onComplete.contentType() : null)
            .set("payload", onComplete != null ? onComplete.payload() : null)
            .set("headers", onComplete != null ? onComplete.headersJson() : null)
            .list(conn, rs -> rs.getLong(1)).getFirst();
    }

    Optional<Long> createIfAbsent(
        Connection conn,
        String name,
        String key,
        @Nullable Integer topicId,
        @Nullable EncodedPush onComplete
    ) throws SQLException {
        Long id = db.sql(CREATE_IF_ABSENT).set("name", name).set("key", key).set("topic", topicId)
            .set("identifier", onComplete != null ? onComplete.identifier() : null)
            .set("content_type", onComplete != null ? onComplete.contentType() : null)
            .set("payload", onComplete != null ? onComplete.payload() : null)
            .set("headers", onComplete != null ? onComplete.headersJson() : null)
            .one(conn, rs -> rs.getLong(1));
        return Optional.ofNullable(id);
    }

    Optional<BatchInfo> findActiveByKey(Connection conn, String key) throws SQLException {
        return Optional.ofNullable(db.sql(FIND_BY_KEY).set("key", key).one(conn, BatchStore::read));
    }

    boolean seal(Connection conn, long batchId) throws SQLException {
        return db.sql(SEAL).set("batch", batchId).update(conn) > 0;
    }

    boolean cancel(Connection conn, long batchId) throws SQLException {
        return db.sql(CANCEL).set("batch", batchId).update(conn) > 0;
    }

    /** Cancels up to {@code limit} waiting tasks belonging to already-cancelled batches. */
    TaskStore.Effect cancelWaiting(Connection conn, int limit) throws SQLException {
        return TaskStore.Effect.of(db.sql(CANCEL_WAITING).set("limit", limit).list(conn, TaskStore.Effect::read));
    }

    /** Completes those of the batches, or of all, that are sealed and have nothing pending. */
    TaskStore.Effect complete(Connection conn, @Nullable Collection<Long> batchIds) throws SQLException {
        return TaskStore.Effect.of(db.sql(COMPLETE).set("batches", batchIds).set("limit", COMPLETE_LIMIT)
            .list(conn, TaskStore.Effect::read));
    }

    int prune(Connection conn, Duration retention, int limit) throws SQLException {
        return db.sql(PRUNE).set("retention", EngineSupport.micros(retention)).set("limit", limit).update(conn);
    }

    List<BatchInfo> list(Connection conn, @Nullable Long batchId, boolean runningOnly, @Nullable Long before, int limit)
            throws SQLException {
        return db.sql(LIST).set("batch", batchId).set("running", runningOnly).set("before", before).set("limit", limit)
            .list(conn, BatchStore::read);
    }

    private static BatchInfo read(ResultSet rs) throws SQLException {
        return BatchInfo.builder(rs.getLong("batch_id"), rs.getString("name"), Codes.batchState(rs.getShort("state")),
                Db.time(rs, "created_at"))
            .total(rs.getInt("total_count")).pending(rs.getInt("pending_count")).succeeded(rs.getInt("succeeded_count"))
            .deadLettered(rs.getInt("dead_letter_count")).cancelled(rs.getInt("cancelled_count"))
            .filtered(rs.getInt("filtered_count")).expired(rs.getInt("expired_count"))
            .onCompleteTopic(rs.getString("on_complete_topic")).onCompleteIdentifier(rs.getString("on_complete_identifier"))
            .sealedAt(Db.instant(rs, "sealed_at")).completedAt(Db.instant(rs, "completed_at")).key(rs.getString("batch_key"))
            .build();
    }
}
