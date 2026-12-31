package io.github.khopland.varde;

import java.time.Instant;
import java.util.List;

import io.github.khopland.varde.VardeAdmin.ConcurrencyOverride;
import io.github.khopland.varde.VardeAdmin.IndexStats;
import io.github.khopland.varde.VardeAdmin.NodeInfo;
import io.github.khopland.varde.VardeAdmin.OutcomeCounts;
import io.github.khopland.varde.VardeAdmin.QueueState;
import io.github.khopland.varde.VardeAdmin.QueuedTask;
import io.github.khopland.varde.VardeAdmin.TopicInfo;
import io.github.khopland.varde.VardeAdmin.TopicQueueSnapshot;

import org.jspecify.annotations.Nullable;

/** Every topic and node as an operator sees them, from {@link VardeAdmin#cluster()}. Nothing here changes anything. */
public interface ClusterAdmin {

    /** Every topic, with its settings, whether it is paused and whether this node works on it. */
    List<TopicInfo> topics();

    /** The nodes that run or stopped recently, newest first. */
    List<NodeInfo> nodes();

    /** The queue depth and the age of the oldest task of every topic, from one query. */
    List<TopicQueueSnapshot> queueSnapshots();

    /**
     * The tasks of every topic that are not finished, or those in this state, by id and thus the oldest first, from one query.
     * For the next page, pass the id of the last one as {@code afterTaskId}.
     */
    List<QueuedTask> queuedTasks(@Nullable QueueState state, long afterTaskId, int limit);

    /**
     * Counts finished tasks by outcome for every topic with {@code from <= completedAt < to}, ordered by topic name.
     * Topics with no outcomes in the window are left out.
     */
    List<OutcomeCounts> outcomeCounts(Instant from, Instant to);

    /** Every concurrency that is set in the database, by topic name. */
    List<ConcurrencyOverride> concurrencies();

    /**
     * Size, estimated bloat and validity of every {@code varde.run_queue} index, from catalog statistics
     * (cheap: no index scan). Bloat is an estimate from the entry count at the last vacuum or analyze and
     * the average key width; it reads 0 for an index that has never been vacuumed or analyzed.
     */
    List<IndexStats> indexStats();
}
