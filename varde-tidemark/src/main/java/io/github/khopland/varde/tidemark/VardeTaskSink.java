package io.github.khopland.varde.tidemark;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.TransactionalSink;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;

import org.jspecify.annotations.Nullable;

/**
 * Tidemark {@link TransactionalSink} that enqueues Varde tasks atomically inside the feed page's
 * commit transaction, batched per topic, and wakes Varde workers only after commit.
 *
 * <p>Works with both {@link FeedSpec#to(io.github.khopland.tidemark.FeedSink)} and published-feed
 * relays ({@code FeedPublication.to(name, sink)}). Mapping runs before any connection is requested;
 * pages that map to no drafts do not acquire a connection.
 *
 * @param <E> event payload type
 */
public final class VardeTaskSink<E> implements TransactionalSink<E> {

    private final Varde varde;
    private final Function<? super FeedEvent<E>, ? extends @Nullable Collection<? extends TaskDraft<?>>> mapper;

    private VardeTaskSink(
        Varde varde,
        Function<? super FeedEvent<E>, ? extends @Nullable Collection<? extends TaskDraft<?>>> mapper
    ) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.mapper = Objects.requireNonNull(mapper, "mapper");
    }

    /**
     * Maps each event to a single {@link TaskDraft} (returning {@code null} skips the event).
     */
    public static <E> VardeTaskSink<E> of(
        Varde varde,
        Function<? super FeedEvent<E>, ? extends @Nullable TaskDraft<?>> mapper
    ) {
        Objects.requireNonNull(mapper, "mapper");
        return new VardeTaskSink<>(varde, event -> {
            TaskDraft<?> draft = mapper.apply(event);
            return draft == null ? List.of() : List.of(draft);
        });
    }

    /**
     * Enqueues each event to {@code topic} using {@link FeedEvent#key()} when non-blank (otherwise
     * {@link FeedEvent#id()}) as the task identifier and {@link FeedEvent#value()} as the task
     * payload.
     */
    public static <T> VardeTaskSink<T> toTopic(Varde varde, TopicRef<T> topic) {
        Objects.requireNonNull(topic, "topic");
        return of(varde, event -> TaskDraft.of(topic, identifierOf(event), event.value()));
    }

    /**
     * Extracts a task identifier and payload from each event and enqueues it on {@code topic}.
     */
    public static <E, T> VardeTaskSink<E> toTopic(
        Varde varde,
        TopicRef<T> topic,
        Function<? super FeedEvent<E>, String> identifier,
        Function<? super FeedEvent<E>, ? extends @Nullable T> payload
    ) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(identifier, "identifier");
        Objects.requireNonNull(payload, "payload");
        return of(varde, event -> TaskDraft.of(topic, identifier.apply(event), payload.apply(event)));
    }

    /**
     * Maps each event to zero or more {@link TaskDraft}s across one or more topics (returning
     * {@code null} or an empty collection skips the event).
     */
    public static <E> VardeTaskSink<E> flatMap(
        Varde varde,
        Function<? super FeedEvent<E>, ? extends @Nullable Collection<? extends TaskDraft<?>>> mapper
    ) {
        return new VardeTaskSink<>(varde, mapper);
    }

    @Override
    public void send(List<FeedEvent<E>> events, FeedContext ctx) {
        Objects.requireNonNull(events, "events");
        Objects.requireNonNull(ctx, "ctx");
        if (events.isEmpty()) {
            return;
        }
        Map<String, List<TaskDraft<?>>> byTopic = new LinkedHashMap<>();
        for (FeedEvent<E> event : events) {
            Collection<? extends TaskDraft<?>> drafts = mapper.apply(event);
            if (drafts == null || drafts.isEmpty()) {
                continue;
            }
            for (TaskDraft<?> draft : drafts) {
                Objects.requireNonNull(draft, "mapped TaskDraft must not be null");
                byTopic.computeIfAbsent(draft.topicName(), _ -> new ArrayList<>()).add(draft);
            }
        }
        if (byTopic.isEmpty()) {
            return;
        }
        Varde.Pusher pusher = varde.on(ctx.connection());
        VardeFeedTasks.pushGrouped(pusher, byTopic);
        ctx.afterCommit(pusher::afterCommit);
    }

    private static String identifierOf(FeedEvent<?> event) {
        String key = event.key();
        return key != null && !key.isBlank() ? key : event.id().toString();
    }
}
