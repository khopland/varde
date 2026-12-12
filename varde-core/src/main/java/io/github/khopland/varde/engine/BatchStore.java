package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchDraft;
import io.github.khopland.varde.VardeAdmin;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.Optional;
import org.jspecify.annotations.Nullable;

/** SQL for creating and reading fan-in batches. Counting finished children lives in {@link BatchSql}. */
final class BatchStore {

    /**
     * Records a batch whose children and callbacks were just pushed in this transaction: links the
     * children and holds the callbacks. Nothing is visible to workers before commit, so no child can
     * finish uncounted.
     */
    static final String SQL_CREATE = Sql.load("batch/create");

    /** Records a batch with no children: finished at once as completed; its callback was pushed ready. */
    static final String SQL_CREATE_EMPTY = Sql.load("batch/create_empty");

    static final String SQL_FIND = Sql.load("batch/find");

    /**
     * Deletes finished batches older than the longest succeeded retention of any topic (7 days when
     * there are no topics), in bounded chunks.
     */
    static final String SQL_PRUNE = Sql.load("batch/prune");

    private final DbClock clock;

    BatchStore(DbClock clock) {
        this.clock = clock;
    }

    long nextId(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT nextval('varde.batch_id_seq')");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }

    /**
     * Links the children and holds the callbacks. {@code slots} holds the callback task id for
     * completed, exhausted, discarded and cancelled (null where no callback applies).
     */
    void create(Connection conn, long batchId, long[] childIds, @Nullable Long[] slots, long[] callbackIds)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_CREATE)) {
            int i = 1;
            ps.setLong(i++, batchId);
            ps.setLong(i++, clock.offsetMicros());
            ps.setInt(i++, childIds.length);
            ps.setInt(i++, childIds.length);
            for (Long slot : slots) {
                setNullableLong(ps, i++, slot);
            }
            ps.setLong(i++, batchId);
            ps.setArray(i++, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(childIds)));
            ps.setArray(i, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(callbackIds)));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                if (rs.getInt(1) != childIds.length || rs.getInt(2) != callbackIds.length) {
                    throw new SQLException("Batch " + batchId + " linked " + rs.getInt(1) + "/" + childIds.length
                        + " children and held " + rs.getInt(2) + "/" + callbackIds.length + " callbacks");
                }
            }
        }
    }

    void createEmpty(Connection conn, long batchId, @Nullable Long completedCallback) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_CREATE_EMPTY)) {
            ps.setLong(1, batchId);
            ps.setLong(2, clock.offsetMicros());
            ps.setLong(3, clock.offsetMicros());
            setNullableLong(ps, 4, completedCallback);
            ps.executeUpdate();
        }
    }

    Optional<VardeAdmin.BatchInfo> find(Connection conn, long batchId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_FIND)) {
            ps.setLong(1, batchId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                Timestamp finished = rs.getTimestamp(3);
                short result = rs.getShort(4);
                boolean hasResult = !rs.wasNull();
                long callback = rs.getLong(5);
                boolean hasCallback = !rs.wasNull();
                return Optional.of(new VardeAdmin.BatchInfo(
                    rs.getLong(1),
                    rs.getTimestamp(2).toInstant(),
                    finished != null ? finished.toInstant() : null,
                    hasResult ? BatchDraft.Result.fromCode(result) : null,
                    hasCallback ? callback : null,
                    rs.getInt(6),
                    rs.getInt(7),
                    rs.getInt(8),
                    rs.getInt(9),
                    rs.getInt(10),
                    rs.getInt(11),
                    rs.getInt(12),
                    rs.getInt(13)
                ));
            }
        }
    }

    int prune(Connection conn, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_PRUNE)) {
            ps.setInt(1, limit);
            return ps.executeUpdate();
        }
    }

    private static void setNullableLong(PreparedStatement ps, int idx, @Nullable Long value) throws SQLException {
        if (value != null) {
            ps.setLong(idx, value);
        } else {
            ps.setNull(idx, Types.BIGINT);
        }
    }
}
