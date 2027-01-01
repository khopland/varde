package io.github.khopland.varde.tidemark;

import java.util.Collection;
import java.util.Objects;
import java.util.function.Function;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.TransactionalSink;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;

import org.jspecify.annotations.Nullable;

/**
 * Entry point for integrating Varde with Tidemark feeds sharing the same Postgres database.
 *
 * <ul>
 *   <li>Register {@link #extension(Varde)} on {@link Feeds.Builder#extension} so feed handlers can
 *       obtain a page-batched {@link VardeFeedTasks} or immediate {@link Varde.Pusher} via
 *       {@link FeedContext#get(Class)}.</li>
 *   <li>Use {@link #taskSink} and {@link #signalSink} with {@link FeedSpec#to} (or published-feed
 *       relays) to push tasks or deliver signals atomically with the feed cursor.</li>
 *   <li>When {@code tidemark-publish} is on the classpath, see {@link VardePublishedFeeds} for
 *       appending events atomically with Varde task completion.</li>
 * </ul>
 */
public final class VardeTidemark {

    private VardeTidemark() {}

    /**
     * Returns a {@link VardeFeedExtension} that registers {@link Varde.Pusher} and
     * {@link VardeFeedTasks} factories on every {@link FeedContext}.
     */
    public static VardeFeedExtension extension(Varde varde) {
        return VardeFeedExtension.of(varde);
    }

    /**
     * Returns an immediate {@link Varde.Pusher} bound to {@code ctx.connection()} with
     * {@code ctx.afterCommit(pusher::afterCommit)} already registered.
     *
     * <p>Use this when a handler needs immediate {@link io.github.khopland.varde.PushResult}s,
     * cancellation/signal counts, or {@link io.github.khopland.varde.Batches}. Prefer registering
     * {@link #extension(Varde)} and calling {@code ctx.get(Varde.Pusher.class)} to reuse one pusher
     * per page, or {@code ctx.get(VardeFeedTasks.class)} to batch pushes across the page without
     * holding a connection while the handler runs.
     */
    public static Varde.Pusher pusher(Varde varde, FeedContext ctx) {
        Objects.requireNonNull(varde, "varde");
        Objects.requireNonNull(ctx, "ctx");
        Varde.Pusher pusher = varde.on(ctx.connection());
        ctx.afterCommit(pusher::afterCommit);
        return pusher;
    }

    /**
     * Returns a {@link VardeFeedTasks} that stages pushes, cancellations, and signals onto
     * {@link FeedContext#beforeCommit}, batching pushes per topic in the page's transaction and
     * waking Varde workers in {@link FeedContext#afterCommit}.
     */
    public static VardeFeedTasks tasks(Varde varde, FeedContext ctx) {
        return VardeFeedTasks.on(varde, ctx);
    }

    /**
     * Returns a {@link TransactionalSink} that maps each event to a {@link TaskDraft} (skipping
     * {@code null} results) and pushes the page batched by topic in the feed's commit transaction.
     */
    public static <E> VardeTaskSink<E> taskSink(
        Varde varde,
        Function<? super FeedEvent<E>, ? extends @Nullable TaskDraft<?>> mapper
    ) {
        return VardeTaskSink.of(varde, mapper);
    }

    /**
     * Returns a {@link TransactionalSink} that pushes each event to {@code topic}, using
     * {@link FeedEvent#key()} when non-blank (otherwise {@link FeedEvent#id()}) as the task
     * identifier and {@link FeedEvent#value()} as the task payload.
     */
    public static <T> VardeTaskSink<T> taskSink(Varde varde, TopicRef<T> topic) {
        return VardeTaskSink.toTopic(varde, topic);
    }

    /**
     * Returns a {@link TransactionalSink} that extracts a task identifier and payload from each
     * event and pushes the page to {@code topic} in the feed's commit transaction.
     */
    public static <E, T> VardeTaskSink<E> taskSink(
        Varde varde,
        TopicRef<T> topic,
        Function<? super FeedEvent<E>, String> identifier,
        Function<? super FeedEvent<E>, ? extends @Nullable T> payload
    ) {
        return VardeTaskSink.toTopic(varde, topic, identifier, payload);
    }

    /**
     * Returns a {@link TransactionalSink} that fans each event out to zero or more
     * {@link TaskDraft}s across one or more topics, pushing the page batched by topic in the
     * feed's commit transaction.
     */
    public static <E> VardeTaskSink<E> multiTaskSink(
        Varde varde,
        Function<? super FeedEvent<E>, ? extends @Nullable Collection<? extends TaskDraft<?>>> mapper
    ) {
        return VardeTaskSink.flatMap(varde, mapper);
    }

    /**
     * Returns a {@link TransactionalSink} that delivers {@code signal} to tasks matching each
     * event's {@link FeedEvent#key()} with {@link FeedEvent#value()} as the signal value. Events
     * with a {@code null} or blank key are skipped.
     */
    public static <S> VardeSignalSink<S> signalSink(Varde varde, SignalRef<S> signal) {
        return VardeSignalSink.of(varde, signal);
    }

    /**
     * Returns a {@link TransactionalSink} that delivers a value-less {@code signal} to tasks
     * matching the identifier extracted from each event (skipping {@code null} or blank
     * identifiers).
     */
    public static <E> VardeSignalSink<E> signalSink(
        Varde varde,
        SignalRef<Void> signal,
        Function<? super FeedEvent<E>, ? extends @Nullable String> identifier
    ) {
        return VardeSignalSink.of(varde, signal, identifier);
    }

    /**
     * Returns a {@link TransactionalSink} that delivers {@code signal} with the extracted
     * identifier and value for each event (skipping {@code null} or blank identifiers).
     */
    public static <E, S> VardeSignalSink<E> signalSink(
        Varde varde,
        SignalRef<S> signal,
        Function<? super FeedEvent<E>, ? extends @Nullable String> identifier,
        Function<? super FeedEvent<E>, ? extends @Nullable S> value
    ) {
        return VardeSignalSink.of(varde, signal, identifier, value);
    }
}
