package io.github.khopland.varde.tidemark;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BinaryOperator;
import java.util.function.Consumer;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;

import org.jspecify.annotations.Nullable;

/**
 * Page-scoped, batched Varde task writer bound to a Tidemark {@link FeedContext}.
 *
 * <p>Operations staged through this class do not acquire {@link FeedContext#connection()} while the
 * handler runs. Instead they flush inside {@link FeedContext#beforeCommit}, grouping consecutive
 * pushes by topic into batched {@link Varde.Pusher#pushAll(List)} calls inside the page's commit
 * transaction, and register {@link Varde.Pusher#afterCommit()} on {@link FeedContext#afterCommit} so
 * Varde workers wake only if the page commits.
 *
 * <p>If the page fails, rolls back to a savepoint during bisection, or runs under
 * {@code dryRunRollback()}, staged operations are discarded or rolled back cleanly without waking
 * workers.
 *
 * <p>Register {@link VardeFeedExtension} (or let Spring Boot auto-configure it) and call
 * {@code ctx.get(VardeFeedTasks.class)} inside feed handlers so all entries in a page share one
 * batch.
 */
public final class VardeFeedTasks {

    private sealed interface Staged {
        record Push(TaskDraft<?> draft) implements Staged {}
        record Cancel(String topicName, String identifier) implements Staged {}
        record SendSignal<S>(SignalRef<S> signal, String identifier, @Nullable S value) implements Staged {}
    }

    private final Varde varde;
    private final FeedContext ctx;
    private final List<Staged> staged = new ArrayList<>();
    private boolean flushScheduled;

    private VardeFeedTasks(Varde varde, FeedContext ctx) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.ctx = Objects.requireNonNull(ctx, "ctx");
    }

    /** Creates a page-scoped writer bound to {@code varde} and {@code ctx}. */
    public static VardeFeedTasks on(Varde varde, FeedContext ctx) {
        return new VardeFeedTasks(varde, ctx);
    }

    /** Stages a single task draft. */
    public void push(TaskDraft<?> draft) {
        stage(new Staged.Push(Objects.requireNonNull(draft, "draft")));
    }

    /** Stages a collection of task drafts, in iteration order. */
    public void pushAll(Collection<? extends TaskDraft<?>> drafts) {
        Objects.requireNonNull(drafts, "drafts");
        for (TaskDraft<?> draft : drafts) {
            push(draft);
        }
    }

    /** Stages a task on {@code topic} with {@link Insertion#APPEND}. */
    public <T> void push(TopicRef<T> topic, String identifier, @Nullable T payload) {
        push(TaskDraft.of(topic, identifier, payload));
    }

    /** Stages a payload-less key-only task on {@code topic} with {@link Insertion#APPEND}. */
    public void push(TopicRef<Void> topic, String identifier) {
        push(TaskDraft.of(topic, identifier));
    }

    /** Stages a task on {@code topic} with {@link Insertion#REPLACE}. */
    public <T> void replace(TopicRef<T> topic, String identifier, @Nullable T payload) {
        push(TaskDraft.builder(topic, identifier).payload(payload).replace().build());
    }

    /** Stages a payload-less task on {@code topic} with {@link Insertion#REPLACE}. */
    public void replace(TopicRef<Void> topic, String identifier) {
        push(TaskDraft.builder(topic, identifier).replace().build());
    }

    /** Stages a task on {@code topic} with {@link Insertion#COALESCE}. */
    public <T> void coalesce(TopicRef<T> topic, String identifier, @Nullable T payload) {
        push(TaskDraft.builder(topic, identifier).payload(payload).coalesce().build());
    }

    /** Stages a payload-less task on {@code topic} with {@link Insertion#COALESCE}. */
    public void coalesce(TopicRef<Void> topic, String identifier) {
        push(TaskDraft.builder(topic, identifier).coalesce().build());
    }

    /** Stages a task on {@code topic} with {@link Insertion#COALESCE} and a custom merge function. */
    public <T> void coalesce(
        TopicRef<T> topic,
        String identifier,
        @Nullable T incoming,
        BinaryOperator<@Nullable T> merge
    ) {
        push(TaskDraft.builder(topic, identifier).payload(incoming).coalesce(merge).build());
    }

    /** Builds and stages a customized draft on {@code topic} (delay, dedup key, priority, headers, etc.). */
    public <T> void draft(TopicRef<T> topic, String identifier, Consumer<TaskDraft.Builder<T>> customizer) {
        Objects.requireNonNull(customizer, "customizer");
        TaskDraft.Builder<T> builder = TaskDraft.builder(topic, identifier);
        customizer.accept(builder);
        push(builder.build());
    }

    /** Builds and stages a customized draft with {@code payload} on {@code topic}. */
    public <T> void draft(
        TopicRef<T> topic,
        String identifier,
        @Nullable T payload,
        Consumer<TaskDraft.Builder<T>> customizer
    ) {
        Objects.requireNonNull(customizer, "customizer");
        TaskDraft.Builder<T> builder = TaskDraft.builder(topic, identifier).payload(payload);
        customizer.accept(builder);
        push(builder.build());
    }

    /** Stages a cancellation of waiting, never-claimed tasks for {@code identifier} on {@code topic}. */
    public void cancelPending(TopicRef<?> topic, String identifier) {
        cancelPending(Objects.requireNonNull(topic, "topic").name(), identifier);
    }

    /** Stages a cancellation of waiting, never-claimed tasks for {@code identifier} on {@code topicName}. */
    public void cancelPending(String topicName, String identifier) {
        stage(new Staged.Cancel(requireNonBlank(topicName, "topicName"), requireNonBlank(identifier, "identifier")));
    }

    /** Stages a signal delivery for {@code identifier}. */
    public <S> void signal(SignalRef<S> signal, String identifier, @Nullable S value) {
        stage(new Staged.SendSignal<>(
            Objects.requireNonNull(signal, "signal"),
            requireNonBlank(identifier, "identifier"),
            value
        ));
    }

    /** Stages a value-less signal delivery for {@code identifier}. */
    public void signal(SignalRef<Void> signal, String identifier) {
        signal(signal, identifier, null);
    }

    private void stage(Staged op) {
        staged.add(op);
        if (!flushScheduled) {
            flushScheduled = true;
            ctx.beforeCommit(this::flush);
        }
    }

    private void flush(Connection conn) {
        flushScheduled = false;
        if (staged.isEmpty()) {
            return;
        }
        List<Staged> ops = List.copyOf(staged);
        staged.clear();
        Varde.Pusher pusher = varde.on(conn);
        Map<String, List<TaskDraft<?>>> byTopic = new LinkedHashMap<>();
        for (Staged op : ops) {
            switch (op) {
                case Staged.Push(TaskDraft<?> draft) ->
                    byTopic.computeIfAbsent(draft.topicName(), _ -> new ArrayList<>()).add(draft);
                case Staged.Cancel(String topicName, String identifier) -> {
                    pushGrouped(pusher, byTopic);
                    pusher.cancelPending(topicName, identifier);
                }
                case Staged.SendSignal<?> send -> {
                    pushGrouped(pusher, byTopic);
                    deliverSignal(pusher, send);
                }
            }
        }
        pushGrouped(pusher, byTopic);
        ctx.afterCommit(pusher::afterCommit);
    }

    private static <S> void deliverSignal(Varde.Pusher pusher, Staged.SendSignal<S> send) {
        pusher.signal(send.signal(), send.identifier(), send.value());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    static void pushGrouped(Varde.Pusher pusher, Map<String, List<TaskDraft<?>>> byTopic) {
        if (byTopic.isEmpty()) {
            return;
        }
        for (List<TaskDraft<?>> drafts : byTopic.values()) {
            pusher.pushAll((List) drafts);
        }
        byTopic.clear();
    }

    private static String requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
