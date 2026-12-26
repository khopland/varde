package io.github.khopland.varde;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import io.github.khopland.varde.VardeAdmin.ActiveTaskInfo;
import io.github.khopland.varde.VardeAdmin.CompletedTask;
import io.github.khopland.varde.VardeAdmin.ConcurrencyOverride;
import io.github.khopland.varde.VardeAdmin.DeadLetterGroup;
import io.github.khopland.varde.VardeAdmin.DeadLetterTask;
import io.github.khopland.varde.VardeAdmin.DeletedTopic;
import io.github.khopland.varde.VardeAdmin.ManualTask;
import io.github.khopland.varde.VardeAdmin.Outcome;
import io.github.khopland.varde.VardeAdmin.OutcomeCounts;
import io.github.khopland.varde.VardeAdmin.OutcomeCursor;
import io.github.khopland.varde.VardeAdmin.QueueState;
import io.github.khopland.varde.VardeAdmin.QueuedTask;
import io.github.khopland.varde.VardeAdmin.RateLimitConflictException;
import io.github.khopland.varde.VardeAdmin.RateLimitOverride;
import io.github.khopland.varde.VardeAdmin.TopicInUseException;
import io.github.khopland.varde.VardeAdmin.TopicStats;

import org.jspecify.annotations.Nullable;

/**
 * One topic as an operator sees it, from {@link VardeAdmin#topic(Class)} or {@link VardeAdmin#topic(String)}. A topic that
 * does not exist has no tasks, and nothing here creates it but {@link #pushRaw}.
 */
public interface TopicAdmin {

    /** How many tasks the topic has in each state. */
    TopicStats stats();

    /** The tasks with these ids that belong to this topic; ids of other topics' tasks are ignored. */
    TaskAdmin tasks(long... taskIds);

    /** {@link #pause(String, String)} without saying why. */
    default boolean pause() {
        return pause(null, null);
    }

    /**
     * Stops claiming tasks of the topic on every node; what runs goes on. Pushes are still accepted.
     *
     * @param reason   why, shown with the topic
     * @param pausedBy who did it
     * @return false if the topic is paused already or unknown
     */
    boolean pause(@Nullable String reason, @Nullable String pausedBy);

    /** Claims tasks of the topic again and wakes its workers on every node. False if the topic was not paused. */
    boolean resume();

    /** The topic's latest dead letters, newest first. */
    List<DeadLetterTask> deadLetters(int limit);

    /**
     * One page of the topic's dead letters by ascending task id. Pass {@code 0} as {@code afterTaskId} for the first page,
     * then the last returned {@link DeadLetterTask#taskId()} for the next.
     */
    List<DeadLetterTask> deadLetters(long afterTaskId, int limit);

    /** Dead letters of this topic grouped by normalized error signature, largest groups first (top 100). */
    default List<DeadLetterGroup> deadLetterGroups() {
        return deadLetterGroups(100);
    }

    /** Dead letters of this topic grouped by normalized error signature, largest groups first. */
    default List<DeadLetterGroup> deadLetterGroups(int limit) {
        throw new UnsupportedOperationException("deadLetterGroups is not supported by this TopicAdmin implementation");
    }

    /**
     * One page of the topic's queued tasks by ascending task id, in one state or, with {@code null}, in any. Pass {@code 0} as
     * {@code afterTaskId} for the first page, then the last returned {@link QueuedTask#taskId()} for the next.
     */
    List<QueuedTask> queuedTasks(@Nullable QueueState state, long afterTaskId, int limit);

    /** The tasks of the topic that run now, with the node and any cancel request. */
    List<ActiveTaskInfo> activeTasks(int limit);

    /** The topic's latest finished tasks, newest first, without dead letters. */
    List<CompletedTask> recentOutcomes(int limit);

    /**
     * One page of the topic's finished tasks with {@code from <= completedAt < to}, newest first. Pass {@code null} as
     * {@code before} for the first page, then {@link OutcomeCursor#of(CompletedTask)} of the last returned row for the next.
     * Only tasks within the topic's retention are there.
     *
     * @param outcome only this outcome, or {@code null} for any
     * @throws IllegalArgumentException if {@code from} is after {@code to} or {@code limit < 1}
     */
    List<CompletedTask> outcomes(Instant from, Instant to, @Nullable Outcome outcome, @Nullable OutcomeCursor before, int limit);

    /**
     * Counts the topic's finished tasks by outcome with {@code from <= completedAt < to}. Every {@link Outcome} is there, with
     * zero when there was none.
     */
    OutcomeCounts outcomeCounts(Instant from, Instant to);

    /** Pushes a task without the Java class of its payload, for consoles and repairs by hand. Returns its id. */
    default long pushRaw(ManualTask task) {
        return pushRaw(List.of(task)).getFirst();
    }

    /** Pushes tasks without the Java class of their payload. Returns their ids. */
    List<Long> pushRaw(List<ManualTask> tasks);

    /** The rate limit that is set for the topic in the database, if any. */
    Optional<RateLimitOverride> rateLimit();

    /** {@link #setRateLimit(int, Duration, int, String, Long)} without a name, whatever is set now. */
    default RateLimitOverride setRateLimit(int permits, Duration per, int burst) {
        return setRateLimit(permits, per, burst, null, null);
    }

    /**
     * Sets a rate limit for the topic, or for a {@code RateLimit} that has this name and is shared by topics. Nodes that run a
     * {@code RateLimit} with {@code syncFromDatabase()} follow it at once.
     *
     * @param updatedBy        who did it
     * @param expectedRevision when given, the limit must have this revision, or 0 if there must be none
     * @throws RateLimitConflictException if someone else changed it
     */
    RateLimitOverride setRateLimit(int permits, Duration per, int burst, @Nullable String updatedBy, @Nullable Long expectedRevision);

    /** {@link #clearRateLimit(Long)}, whatever is set now. */
    default boolean clearRateLimit() {
        return clearRateLimit(null);
    }

    /**
     * Removes the rate limit from the database, so that nodes go back to the one in their code. False if there was none.
     *
     * @throws RateLimitConflictException if {@code expectedRevision} is given and someone else changed it
     */
    boolean clearRateLimit(@Nullable Long expectedRevision);

    /** The concurrency that is set for the topic in the database, if any. */
    Optional<ConcurrencyOverride> concurrency();

    /**
     * Changes how many tasks of the topic run at once, or with a {@link BatchHandler} how many batches, on nodes that already
     * run. They follow with their next heartbeat, and it holds until {@link #clearConcurrency()}, also for nodes that start
     * later. When it is lowered, handlers that run are left to finish. It replaces what was set before, so a value that is
     * {@code null} goes back to the one in the code of each node.
     *
     * @param perNode the most on each node, instead of its {@link TopicOptions#concurrency()}, or {@code null}
     * @param cluster about how many on all nodes together, which share it out as with
     *                {@link TopicOptions.Builder#clusterConcurrency}, or {@code null}
     */
    ConcurrencyOverride setConcurrency(@Nullable Integer perNode, @Nullable Integer cluster);

    /** Removes the concurrency from the database, so that nodes go back to the one in their code. False if there was none. */
    boolean clearConcurrency();

    /**
     * Deletes a retired or renamed topic for good, with its dead letters and finished tasks.
     *
     * <p>Throws {@link TopicInUseException} and changes nothing when
     * <ul>
     *   <li>this node registers the topic (as a worker, producer-only or settings-owning topic),</li>
     *   <li>another running node handles the topic,</li>
     *   <li>the topic still has queued tasks (cancel them or let them finish first), or</li>
     *   <li>a {@code varde-recurring} schedule, paused or not, pushes to the topic.</li>
     * </ul>
     *
     * <p>Postgres does not know which nodes only push to the topic. Delete it once those have been deployed without it too: a
     * node that still knows the topic would go on pushing to the deleted id, and those tasks never run and are shown nowhere.
     * A push to the same name afterwards creates a new topic with a new id.
     *
     * <p>The topic goes in one transaction, and its finished tasks after that in batches. If that is interrupted, the next
     * node that starts and runs tasks deletes the rest. Topic ids are never used again.
     *
     * @return what was deleted, or empty if no topic has this name
     */
    Optional<DeletedTopic> delete();
}
