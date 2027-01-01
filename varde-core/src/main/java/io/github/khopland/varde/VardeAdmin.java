package io.github.khopland.varde;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import org.jspecify.annotations.Nullable;

/**
 * Looks at and changes what is in the queue, on every node and for tasks of any kind: {@link Varde#admin()}.
 *
 * <p>{@link #topic(TopicRef)} has what concerns one topic, {@link #tasks} what can be done to tasks, by their ids or by a
 * bounded {@link TaskSelector}, {@link #batches()} what concerns batches, {@link #cluster()} what can be read about all topics
 * and nodes, and this interface the rest:
 *
 * <pre>{@code
 * admin.topic(ORDERS).pause("the ERP is down", "kari");
 * admin.tasks(4711).cancel();
 *
 * TaskAdmin refused = admin.tasks(TaskSelector.builder(ORDERS).errorContains("Connection refused").limit(1_000).build());
 * while (refused.revive() > 0) { }
 * }</pre>
 *
 * <p>Every change commits on its own, whatever transaction the caller has open.
 */
public interface VardeAdmin {

    /**
     * This API with a limit on how long each of its statements may run, rounded up to whole seconds; one
     * that takes longer fails with a {@link VardeException}. For callers that shouldn't wait on a slow
     * query, or keep the database busy with it, such as a dashboard. Without this there is no limit but
     * the database's.
     */
    VardeAdmin withQueryTimeout(Duration timeout);

    /**
     * This API for someone, whose name goes into {@link #history()} with everything they change, and to where a pause or a
     * discard says who did it, unless that call has another name:
     *
     * <pre>{@code
     * admin.by("kari").tasks(4711).cancel();
     * }</pre>
     */
    VardeAdmin by(String name);

    /** Who did what by hand, and when. */
    AdminHistory history();

    /** One topic: its tasks, its history, and whether it is paused. */
    default TopicAdmin topic(TopicRef<?> topic) {
        return topic(Objects.requireNonNull(topic, "topic").name());
    }

    /** One topic by name, also one that this node knows nothing about. */
    TopicAdmin topic(String topic);

    /** The tasks with these ids, whatever their topic. See {@link TopicAdmin#tasks(long...)} for those of one topic. */
    TaskAdmin tasks(long... taskIds);

    /** The tasks that {@code selector} picks at the time of each call. */
    TaskAdmin tasks(TaskSelector selector);

    /** The batches of {@link Varde#batches()}. */
    BatchAdmin batches();

    /** Every topic and node, and the state of the queue as a whole. */
    ClusterAdmin cluster();

    // ---- one task ----

    /** The task with this id, queued or finished. */
    Optional<TaskSummary> find(long taskId);

    /**
     * Exports a self-contained repro bundle for a task (queued or retained in outcome history), including its payload,
     * headers, cursor, saved {@link Task#once} step results, signals, schedule time, batch metadata, and failed
     * attempt errors.
     *
     * <p>Does not record outbound HTTP calls or domain database reads made outside {@code task.once(...)}. Load the
     * exported JSON in {@code varde-junit} via {@code TestTask.fromExport(...)} or {@code VardeTester.seedExport(...)}.
     *
     * @return the exported bundle, or empty if the task is unknown or no longer kept
     */
    default Optional<TaskExport> exportTask(long taskId) {
        return exportTask(taskId, ExportOptions.defaults());
    }

    /**
     * As {@link #exportTask(long)}, applying {@code options} to redact sensitive headers, payload, or step state
     * before sharing or committing the bundle.
     */
    Optional<TaskExport> exportTask(long taskId, ExportOptions options);

    /**
     * What is wrong with the queue now, and what to do about it: topics that stand still and why, transactions that keep
     * Postgres from cleaning up, connections that are short, settings that differ, and so on. What concerns nodes is about
     * this one. It answers within some ten seconds when the database doesn't, and says so if it could not check something.
     */
    Diagnosis diagnose();

    /**
     * Why a task does not run, or what it does instead: that its topic is paused, that another task of its key runs, that a
     * rate limit holds it back, and so on. What concerns nodes is about this one. Empty if the task is unknown or no longer
     * kept.
     */
    Optional<TaskExplanation> explain(long taskId);

    /**
     * The failed attempts recorded for a task, newest first: the latest 20 per task. Kept while the task
     * is queued or dead-lettered, and for the topic's retention after it finishes. A revived dead letter
     * gets a new task id; its earlier history stays under the old id.
     */
    List<AttemptError> attemptErrors(long taskId);

    /** {@link #lineage(long, int)} with up to 1,000 tasks. */
    default List<TaskSummary> lineage(long taskId) {
        return lineage(taskId, 1_000);
    }

    /**
     * The task that led to this one in the end and everything that came of it, by ascending task id. Empty if the task is
     * unknown or no longer kept.
     */
    List<TaskSummary> lineage(long taskId, int limit);

    /**
     * Revives a dead letter with another payload, which has to be one that the topic's {@link PayloadCodec} can read.
     *
     * @return the new task id, or empty if {@code taskId} is not a dead letter of {@code topic}
     */
    <T> Optional<Long> reviveWithPayload(TopicRef<T> topic, long taskId, @Nullable T newPayload);

    /**
     * Revives a dead letter with another payload, given as it is stored: bytes in the format {@code contentType} names,
     * such as JSON text for {@code "json"}. This is what {@code /varde/admin} and the dashboard use, which do not know the
     * payload's Java type. If this node has a handler for the topic, also one that it does not run, the payload has to be one
     * that its {@link PayloadCodec} can read, or this throws {@link IllegalArgumentException}; otherwise it is not checked.
     * {@link #history()} records it
     * as a revive "with a new payload".
     *
     * @return the new task id, or empty if {@code taskId} is not a dead letter
     */
    Optional<Long> reviveWithPayload(long taskId, String contentType, byte @Nullable [] newPayload);

    /**
     * Tries to decode the payloads of the tasks that {@code selector} matches in {@code scope}, as the payload type that this
     * node knows the topic by, and changes nothing. Before a deploy it tells which queued tasks the new release cannot read,
     * and before a bulk revive or replay which tasks would only fail again. The node need not run the topic's handler: one
     * that knows it as a {@linkplain Varde.Builder#producerTopic producer topic} can check it too. Pages like the other calls:
     * up to {@link TaskSelector#limit()} tasks, from {@link TaskSelector#afterTaskId()} on, whose payloads it reads at once.
     *
     * @throws IllegalStateException if this node does not know the topic, or has no codec for its payloads
     */
    List<DecodeCheck> checkDecode(SelectorScope scope, TaskSelector selector);

    /**
     * Pushes a finished task again: a new task with the same topic, identifier, payload and headers, whose parent is the
     * original.
     *
     * @return the new task id, or empty if the task is not kept, or without its payload
     */
    Optional<Long> replay(long taskId);

    /**
     * As {@link #replay(long)}, only if the task finished at exactly {@code completedAt}, which guards against
     * replaying a different run of the task than the one an operator looked at.
     */
    Optional<Long> replay(long taskId, Instant completedAt);

    // ---- many tasks ----

    /**
     * Replays up to {@link TaskSelector#limit()} finished tasks, the lowest ids above {@link TaskSelector#afterTaskId()} first. They
     * stay where they are, so page with {@link ReplayResult#lastTaskId()}, and bound the selection with
     * {@link TaskSelector.Builder#completedBetween(Instant, Instant) completedBetween(from, to)} so that later pages don't pick up
     * the replayed tasks when they have finished:
     *
     * <pre>{@code
     * TaskSelector sel = TaskSelector.builder(topic).completedBetween(from, to).limit(1_000).build();
     * for (ReplayResult r = admin.replay(sel); r.replayed() > 0; r = admin.replay(sel.withAfterTaskId(r.lastTaskId()))) { }
     * }</pre>
     *
     * Accepts identifier, headers, created, completed, outcome and error filters. Skips tasks whose payload is not kept.
     */
    ReplayResult replay(TaskSelector selector);

    /** How many tasks {@code selector} matches in {@code scope}, whatever its {@link TaskSelector#limit()}. */
    long count(SelectorScope scope, TaskSelector selector);

    /** Up to {@link TaskSelector#limit()} tasks that {@code selector} matches in {@code scope}, by ascending task id. */
    default List<TaskSummary> preview(SelectorScope scope, TaskSelector selector) {
        return query(scope, selector, false);
    }

    /**
     * One page of the tasks that {@code selector} matches in {@code scope}, by task id. Page with
     * {@link TaskSelector#withAfterTaskId(long)}, or with {@link TaskSelector#withBeforeTaskId(long)} when {@code descending}.
     */
    List<TaskSummary> query(SelectorScope scope, TaskSelector selector, boolean descending);

    /** Tasks of every topic with exactly this identifier, newest id first. */
    List<TaskSummary> searchByIdentifier(String identifier, int limit);

    /**
     * The id of the task that was created closest to a time.
     *
     * @param preceding when {@code true}, the highest task id created at or before {@code timestamp};
     *                  when {@code false}, the lowest task id created at or after {@code timestamp}
     */
    Optional<Long> resolveTaskId(Instant timestamp, boolean preceding);
}
