package io.github.khopland.varde;

import java.time.Instant;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * Something that was done by hand, from {@link VardeAdmin#history()}. A call that changed tasks of several topics gives one
 * for each topic, and a call that changed nothing gives none.
 *
 * @param id      higher for a later one, to page by
 * @param topic   the name of the topic, which may be deleted since. Null for a batch, which can have tasks of several topics
 * @param batchId the batch that was cancelled
 * @param who     the name given to {@link VardeAdmin#by}, or with the call itself. Null if there was none
 * @param node    the node that the call was made on
 * @param detail  why, or what was set: the reason, the new time, priority or rate limit, or the name of the batch
 * @param tasks   how many tasks it changed
 * @param taskIds the first {@value #MAX_IDS} of those tasks, or only the one that {@link AdminHistory#ofTask} was asked about
 * @param copyIds after a revive or replay, the task that each of {@code taskIds} was queued again as
 */
public record AdminAction(
    long id,
    Instant at,
    Kind kind,
    @Nullable String topic,
    @Nullable Long batchId,
    @Nullable String who,
    String node,
    @Nullable String detail,
    int tasks,
    List<Long> taskIds,
    List<Long> copyIds
) {
    /** So many ids at most are in {@link #taskIds}. */
    public static final int MAX_IDS = 100;

    public AdminAction {
        taskIds = List.copyOf(taskIds);
        copyIds = List.copyOf(copyIds);
    }

    /** What was done. */
    public enum Kind {
        /** {@link TaskAdmin#cancel()}. */
        CANCEL,
        /** {@link TaskAdmin#runNow()}. */
        RUN_NOW,
        /** {@link TaskAdmin#reschedule(Instant)}. */
        RESCHEDULE,
        /** {@link TaskAdmin#reprioritize(int)}. */
        REPRIORITIZE,
        /** {@link TaskAdmin#suspend(String)}. */
        SUSPEND,
        /** {@link TaskAdmin#resume()}. */
        RESUME,
        /** {@link TaskAdmin#revive()}, or {@link VardeAdmin#reviveWithPayload}. */
        REVIVE,
        /** {@link TaskAdmin#discard(String, String)}. */
        DISCARD,
        /** {@link VardeAdmin#replay(long)}. */
        REPLAY,
        /** {@link TopicAdmin#pushRaw(List)}. */
        PUSH,
        /** {@link BatchAdmin#cancel(long)}. */
        CANCEL_BATCH,
        /** {@link TopicAdmin#pause(String, String)}. */
        PAUSE_TOPIC,
        /** {@link TopicAdmin#resume()}. */
        RESUME_TOPIC,
        /** {@link TopicAdmin#delete()}. */
        DELETE_TOPIC,
        /** {@link TopicAdmin#setRateLimit(int, java.time.Duration, int)}. */
        SET_RATE_LIMIT,
        /** {@link TopicAdmin#clearRateLimit()}. */
        CLEAR_RATE_LIMIT,
        /** {@link TopicAdmin#setConcurrency(Integer, Integer)}. */
        SET_CONCURRENCY,
        /** {@link TopicAdmin#clearConcurrency()}. */
        CLEAR_CONCURRENCY,
        /** Forked a workflow run into a new run from a past step. */
        FORK_WORKFLOW,
        /** Patched and resumed a workflow run in place from a past step. */
        PATCH_WORKFLOW,
        /** Something that only a newer version of Varde does. */
        OTHER
    }
}
