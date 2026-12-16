package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicFamily;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.LiveBridge;
import io.github.khopland.varde.feed.source.LiveSource;
import io.github.khopland.varde.feed.source.ReverseCursorSource;

import org.jspecify.annotations.Nullable;

/**
 * Immutable declaration of a feed read by {@link VardeFeeds}.
 *
 * <p>Configure fluently without a separate {@code build()} step:
 * <pre>{@code
 * Feed<FeedItem> releases = Feed.of("releases", WebFeeds.atom("https://example.com/releases.atom"))
 *     .filter(item -> item.title() != null)
 *     .onPage((items, conn) -> repo.saveBatch(conn, items))
 *     .to(RELEASES, FeedItem::id, FeedItem::title)
 *     .pollInterval(Duration.ofMinutes(1));
 * }</pre>
 *
 * <p>Filters run in memory immediately after reading a page, before any task serialization or
 * database writes. Direct DB writers ({@link #onEntry}, {@link #onPage}) and task routes
 * ({@link #to}, {@link #toDraft}, {@link #route}) may be used alone or together; everything commits
 * atomically with the feed cursor advance.
 *
 * @param <E> feed entry type
 */
public final class Feed<E> {

    public static final int MAX_NAME_LENGTH = 64;
    public static final int MAX_PARTITION_LENGTH = 120;
    public static final int DEFAULT_PAGE_SIZE = FeedOptions.DEFAULT_PAGE_SIZE;
    public static final Duration DEFAULT_POLL_INTERVAL = FeedOptions.DEFAULT_POLL_INTERVAL;
    public static final int DEFAULT_CONCURRENCY = FeedOptions.DEFAULT_CONCURRENCY;

    private static final Pattern NAME_PATTERN = Pattern.compile("[a-z0-9][a-z0-9_-]{0," + (MAX_NAME_LENGTH - 1) + "}");

    private final String name;
    private final FeedSource source;
    private final FeedOptions options;
    private final FeedDirection direction;
    private final @Nullable Predicate<E> filter;
    private final @Nullable Predicate<E> stopWhen;
    private final @Nullable Function<E, @Nullable String> dedupKeyFn;
    private final List<Routing<E>> routes;
    private final List<FeedDispatcher<E>> dispatchers;
    private final List<TopicRef<?>> targets;
    private final List<PageWriter<E>> pageWriters;
    private final List<EntryWriter<E>> entryWriters;
    private final List<Runnable> resetRunnables;
    private final List<Consumer<String>> partitionResetHooks;
    private final TopicRef<String> topic;

    private Feed(
        String name,
        FeedSource source,
        FeedOptions options,
        FeedDirection direction,
        @Nullable Predicate<E> filter,
        @Nullable Predicate<E> stopWhen,
        @Nullable Function<E, @Nullable String> dedupKeyFn,
        List<Routing<E>> routes,
        List<FeedDispatcher<E>> dispatchers,
        List<TopicRef<?>> targets,
        List<PageWriter<E>> pageWriters,
        List<EntryWriter<E>> entryWriters,
        List<Runnable> resetRunnables,
        List<Consumer<String>> partitionResetHooks
    ) {
        this.name = name;
        this.source = source;
        this.options = options;
        this.direction = direction;
        this.filter = filter;
        this.stopWhen = stopWhen;
        this.dedupKeyFn = dedupKeyFn;
        this.routes = List.copyOf(routes);
        this.dispatchers = List.copyOf(dispatchers);
        this.targets = List.copyOf(targets);
        this.pageWriters = List.copyOf(pageWriters);
        this.entryWriters = List.copyOf(entryWriters);
        this.resetRunnables = List.copyOf(resetRunnables);
        this.partitionResetHooks = List.copyOf(partitionResetHooks);
        this.topic = TopicRef.of("feed." + name, String.class);
    }

    /** Declares a feed backed by a {@link CursorSource} (Atom, RSS, JSON-Seq, NDJSON, SSE, Kafka, etc.). */
    public static <E> Feed<E> of(String name, CursorSource<E, ?> source) {
        return create(name, Objects.requireNonNull(source, "source"));
    }

    /** Declares a feed backed by an {@link AckSource} (RabbitMQ, SQS, Pub/Sub, etc.). */
    public static <E> Feed<E> of(String name, AckSource<E, ?> source) {
        return create(name, Objects.requireNonNull(source, "source"));
    }

    /** Declares a feed backed by a push-only {@link LiveSource} wrapped in a default {@link LiveBridge}. */
    public static <E> Feed<E> of(String name, LiveSource<E> source) {
        return create(name, LiveBridge.builder(Objects.requireNonNull(source, "source")).build());
    }

    private static <E> Feed<E> create(String name, FeedSource source) {
        Objects.requireNonNull(name, "name");
        if (!NAME_PATTERN.matcher(name).matches()) {
            throw new IllegalArgumentException(
                "Feed name must match [a-z0-9][a-z0-9_-]{0," + (MAX_NAME_LENGTH - 1) + "}, not '" + name + "'");
        }
        return new Feed<>(
            name, source, FeedOptions.defaults(), FeedDirection.FORWARD, null, null, null,
            List.of(), List.of(), List.of(), List.of(), List.of(), List.of(), List.of());
    }

    /**
     * Adds a fast in-memory predicate evaluated immediately after reading a page, before any
     * {@link TaskDraft} creation or DB writes. Chained filters are AND-combined.
     */
    public Feed<E> filter(Predicate<? super E> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        Predicate<E> combined = this.filter == null
            ? predicate::test
            : entry -> this.filter.test(entry) && predicate.test(entry);
        return new Feed<>(
            name, source, options, direction, combined, stopWhen, dedupKeyFn, routes, dispatchers, targets,
            pageWriters, entryWriters, resetRunnables, partitionResetHooks);
    }

    /**
     * Enables persistent cross-page deduplication keyed by {@code keyFn}. Keys are stored in
     * {@code varde.feed_seen_key} inside the same transaction as direct writers, downstream task
     * pushes, and cursor advance. Returning {@code null} for an entry bypasses deduplication for
     * that entry.
     */
    public Feed<E> deduplicateBy(Function<? super E, @Nullable String> keyFn) {
        Objects.requireNonNull(keyFn, "keyFn");
        Function<E, @Nullable String> fn = keyFn::apply;
        return new Feed<>(
            name, source, options, direction, filter, stopWhen, fn, routes, dispatchers, targets,
            pageWriters, entryWriters, resetRunnables, partitionResetHooks);
    }

    /**
     * Sets the reading direction for this cursor-backed feed (default {@link FeedDirection#FORWARD}).
     * {@link FeedDirection#BACKWARD} and {@link FeedDirection#BACKWARD_THEN_FORWARD} require a
     * {@link ReverseCursorSource}.
     */
    public Feed<E> direction(FeedDirection direction) {
        Objects.requireNonNull(direction, "direction");
        if (direction != FeedDirection.FORWARD && acknowledged()) {
            throw new IllegalStateException("Feed '" + name + "' reads an AckSource and only supports FeedDirection.FORWARD");
        }
        if (direction.startsBackward() && !(source instanceof ReverseCursorSource<?, ?>)) {
            throw new IllegalStateException(
                "Feed '" + name + "' requires a ReverseCursorSource for direction " + direction);
        }
        return new Feed<>(
            name, source, options, direction, filter, stopWhen, dedupKeyFn, routes, dispatchers, targets,
            pageWriters, entryWriters, resetRunnables, partitionResetHooks);
    }

    /**
     * Registers a stop predicate evaluated on each read entry in page order. When an entry matches,
     * neither that entry nor any later entry on the page is processed, and the current pass ends
     * (marking the partition completed, or switching to forward reading for
     * {@link FeedDirection#BACKWARD_THEN_FORWARD}). Chained predicates are OR-combined.
     */
    public Feed<E> stopWhen(Predicate<? super E> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        if (acknowledged()) {
            throw new IllegalStateException("Feed '" + name + "' reads an AckSource and does not support stopWhen");
        }
        Predicate<E> combined = this.stopWhen == null
            ? predicate::test
            : entry -> this.stopWhen.test(entry) || predicate.test(entry);
        return new Feed<>(
            name, source, options, direction, filter, combined, dedupKeyFn, routes, dispatchers, targets,
            pageWriters, entryWriters, resetRunnables, partitionResetHooks);
    }

    /**
     * Routes each accepted entry to {@code topic}, using {@code idFn} as both task identifier and
     * dedup key, and {@code payloadFn} as the task payload.
     */
    public <T> Feed<E> to(
        TopicRef<T> topic,
        Function<? super E, String> idFn,
        Function<? super E, @Nullable T> payloadFn
    ) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(idFn, "idFn");
        Objects.requireNonNull(payloadFn, "payloadFn");
        return toDraft(topic, entry -> {
            String id = Objects.requireNonNull(idFn.apply(entry), "entry identifier");
            return TaskDraft.builder(topic, id)
                .payload(payloadFn.apply(entry))
                .dedupKey(id)
                .build();
        });
    }

    /**
     * Routes each accepted entry directly to {@code topic} as its own payload, using {@code idFn}
     * as both task identifier and dedup key.
     */
    public Feed<E> to(TopicRef<E> topic, Function<? super E, String> idFn) {
        return to(topic, idFn, Function.identity());
    }

    /**
     * Routes each accepted entry to {@code topic}, using {@code idFn} as both task identifier and
     * dedup key, and {@code payloadFn} as the task payload.
     */
    public <T> Feed<E> to(
        Topic<T> topic,
        Function<? super E, String> idFn,
        Function<? super E, @Nullable T> payloadFn
    ) {
        Objects.requireNonNull(topic, "topic");
        return to(topic.ref(), idFn, payloadFn);
    }

    /**
     * Routes each accepted entry directly to {@code topic} as its own payload, using {@code idFn}
     * as both task identifier and dedup key.
     */
    public Feed<E> to(Topic<E> topic, Function<? super E, String> idFn) {
        Objects.requireNonNull(topic, "topic");
        return to(topic.ref(), idFn);
    }

    /**
     * Routes each accepted entry to a key-only {@link Topic}{@code <Void>}, using {@code idFn} as
     * both task identifier and dedup key.
     */
    public Feed<E> toKey(Topic<Void> topic, Function<? super E, String> idFn) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(idFn, "idFn");
        return toDraft(topic.ref(), entry -> {
            String id = Objects.requireNonNull(idFn.apply(entry), "entry identifier");
            return TaskDraft.builder(topic.ref(), id).dedupKey(id).build();
        });
    }

    /**
     * Routes each accepted entry to a {@link TopicFamily} member selected by {@code keyFn}, using
     * {@code idFn} as both task identifier and dedup key.
     */
    public <K, T> Feed<E> to(
        TopicFamily<K, T> family,
        Function<? super E, K> keyFn,
        Function<? super E, String> idFn,
        Function<? super E, @Nullable T> payloadFn
    ) {
        Objects.requireNonNull(family, "family");
        Objects.requireNonNull(keyFn, "keyFn");
        Objects.requireNonNull(idFn, "idFn");
        Objects.requireNonNull(payloadFn, "payloadFn");
        return dispatch((entry, sink) -> {
            K key = Objects.requireNonNull(keyFn.apply(entry), "family key");
            String id = Objects.requireNonNull(idFn.apply(entry), "entry identifier");
            sink.draft(family.at(key), id, payloadFn.apply(entry)).dedupKey(id).push();
        });
    }

    /**
     * Routes each accepted entry to a key-only {@link TopicFamily} member selected by
     * {@code keyFn}, using {@code idFn} as both task identifier and dedup key.
     */
    public <K> Feed<E> to(
        TopicFamily<K, Void> family,
        Function<? super E, K> keyFn,
        Function<? super E, String> idFn
    ) {
        Objects.requireNonNull(family, "family");
        Objects.requireNonNull(keyFn, "keyFn");
        Objects.requireNonNull(idFn, "idFn");
        return dispatch((entry, sink) -> {
            K key = Objects.requireNonNull(keyFn.apply(entry), "family key");
            String id = Objects.requireNonNull(idFn.apply(entry), "entry identifier");
            sink.draft(family.at(key), id).dedupKey(id).push();
        });
    }

    /**
     * Routes each accepted entry to zero or one custom {@link TaskDraft} targeting {@code topic}
     * (escape hatch for custom headers, priority, delay, or dedup keys). Return {@code null} to skip.
     */
    public <T> Feed<E> toDraft(TopicRef<T> topic, Function<? super E, @Nullable TaskDraft<T>> mapper) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(mapper, "mapper");
        List<Routing<E>> nextRoutes = new ArrayList<>(routes);
        nextRoutes.add(entry -> {
            TaskDraft<T> draft = mapper.apply(entry);
            if (draft == null) {
                return List.of();
            }
            if (!draft.topic().name().equals(topic.name())) {
                throw new IllegalArgumentException(
                    "Draft targeted topic '" + draft.topic().name() + "' instead of declared '" + topic.name() + "'");
            }
            return List.of(draft);
        });
        List<TopicRef<?>> nextTargets = new ArrayList<>(targets);
        nextTargets.add(topic);
        return new Feed<>(
            name, source, options, direction, filter, stopWhen, dedupKeyFn, nextRoutes, dispatchers, nextTargets,
            pageWriters, entryWriters, resetRunnables, partitionResetHooks);
    }

    /** Routes each accepted entry to zero or one custom {@link TaskDraft} targeting {@code topic}. */
    public <T> Feed<E> toDraft(Topic<T> topic, Function<? super E, @Nullable TaskDraft<T>> mapper) {
        Objects.requireNonNull(topic, "topic");
        return toDraft(topic.ref(), mapper);
    }

    /** Adds a dynamic router returning zero or more {@link TaskDraft}s per accepted entry. */
    public Feed<E> route(Routing<E> routing) {
        Objects.requireNonNull(routing, "routing");
        List<Routing<E>> nextRoutes = new ArrayList<>(routes);
        nextRoutes.add(routing);
        return new Feed<>(
            name, source, options, direction, filter, stopWhen, dedupKeyFn, nextRoutes, dispatchers, targets,
            pageWriters, entryWriters, resetRunnables, partitionResetHooks);
    }

    /**
     * Adds a fluent dispatcher receiving each accepted entry and a {@link FeedSink} supporting
     * {@link Topic} and {@link TopicFamily#at(Object)} pushes, replacements, coalescing, and
     * delayed drafts.
     */
    public Feed<E> dispatch(FeedDispatcher<E> dispatcher) {
        Objects.requireNonNull(dispatcher, "dispatcher");
        List<FeedDispatcher<E>> nextDispatchers = new ArrayList<>(dispatchers);
        nextDispatchers.add(dispatcher);
        return new Feed<>(
            name, source, options, direction, filter, stopWhen, dedupKeyFn, routes, nextDispatchers, targets,
            pageWriters, entryWriters, resetRunnables, partitionResetHooks);
    }

    /**
     * Registers a callback invoked when this feed is reset via
     * {@link FeedHandle#resetAndRestart()} or {@link VardeFeeds#resetAndRestart(String)}.
     */
    public Feed<E> onReset(Runnable action) {
        Objects.requireNonNull(action, "action");
        List<Runnable> nextReset = new ArrayList<>(resetRunnables);
        nextReset.add(action);
        return new Feed<>(
            name, source, options, direction, filter, stopWhen, dedupKeyFn, routes, dispatchers, targets,
            pageWriters, entryWriters, nextReset, partitionResetHooks);
    }

    /**
     * Registers a per-partition callback invoked for each partition reset via
     * {@link FeedHandle#resetAndRestart()} or {@link FeedHandle#resetAndRestart(String)}.
     */
    public Feed<E> onReset(Consumer<String> partitionAction) {
        Objects.requireNonNull(partitionAction, "partitionAction");
        List<Consumer<String>> nextHooks = new ArrayList<>(partitionResetHooks);
        nextHooks.add(partitionAction);
        return new Feed<>(
            name, source, options, direction, filter, stopWhen, dedupKeyFn, routes, dispatchers, targets,
            pageWriters, entryWriters, resetRunnables, nextHooks);
    }

    /**
     * Registers a direct JDBC writer invoked for each accepted entry inside the cursor-advance
     * transaction — no downstream Varde task is created unless also routed via {@link #to}.
     */
    public Feed<E> onEntry(EntryWriter<E> writer) {
        Objects.requireNonNull(writer, "writer");
        List<EntryWriter<E>> nextWriters = new ArrayList<>(entryWriters);
        nextWriters.add(writer);
        return new Feed<>(
            name, source, options, direction, filter, stopWhen, dedupKeyFn, routes, dispatchers, targets,
            pageWriters, nextWriters, resetRunnables, partitionResetHooks);
    }

    /**
     * Registers a direct JDBC batch writer invoked once per non-empty accepted page inside the
     * cursor-advance transaction — ideal for bulk inserts with zero per-entry task overhead.
     */
    public Feed<E> onPage(PageWriter<E> writer) {
        Objects.requireNonNull(writer, "writer");
        List<PageWriter<E>> nextWriters = new ArrayList<>(pageWriters);
        nextWriters.add(writer);
        return new Feed<>(
            name, source, options, direction, filter, stopWhen, dedupKeyFn, routes, dispatchers, targets,
            nextWriters, entryWriters, resetRunnables, partitionResetHooks);
    }

    public Feed<E> options(FeedOptions options) {
        Objects.requireNonNull(options, "options");
        if (options.poisonPolicy() == PoisonPolicy.DEAD_LETTER && !acknowledged()) {
            throw new IllegalStateException("Feed '" + name + "' reads a cursor source, which can't dead-letter an entry");
        }
        return new Feed<>(
            name, source, options, direction, filter, stopWhen, dedupKeyFn, routes, dispatchers, targets,
            pageWriters, entryWriters, resetRunnables, partitionResetHooks);
    }

    public Feed<E> pageSize(int pageSize) {
        return options(options.withPageSize(pageSize));
    }

    public Feed<E> pollInterval(Duration pollInterval) {
        return options(options.withPollInterval(pollInterval));
    }

    public Feed<E> concurrency(int concurrency) {
        return options(options.withConcurrency(concurrency));
    }

    /**
     * Starts this feed paused when its row is first inserted into {@code varde.feed}. Existing rows
     * retain their persisted pause state across restarts.
     */
    public Feed<E> startPaused(@Nullable Boolean startPaused) {
        return options(options.withStartPaused(startPaused));
    }

    /**
     * What to do with a delivery that can't be decoded, filtered or routed (default
     * {@link PoisonPolicy#HALT}). Only acknowledged feeds can dead-letter; cursor feeds always halt.
     *
     * @throws IllegalStateException for {@link PoisonPolicy#DEAD_LETTER} on a cursor feed
     */
    public Feed<E> poisonPolicy(PoisonPolicy poisonPolicy) {
        Objects.requireNonNull(poisonPolicy, "poisonPolicy");
        if (poisonPolicy == PoisonPolicy.DEAD_LETTER && !acknowledged()) {
            throw new IllegalStateException("Feed '" + name + "' reads a cursor source, which can't dead-letter an entry");
        }
        return options(options.withPoisonPolicy(poisonPolicy));
    }

    public String name() {
        return name;
    }

    public FeedSource source() {
        return source;
    }

    public FeedOptions options() {
        return options;
    }

    public boolean acknowledged() {
        return source instanceof AckSource<?, ?>;
    }

    public TopicRef<String> topic() {
        return topic;
    }

    public List<TopicRef<?>> targets() {
        return targets;
    }

    public int pageSize() {
        return options.pageSize();
    }

    public Duration pollInterval() {
        return options.pollInterval();
    }

    public int concurrency() {
        return options.concurrency();
    }

    public PoisonPolicy poisonPolicy() {
        return options.poisonPolicy();
    }

    public @Nullable Boolean startPaused() {
        return options.startPaused();
    }

    public FeedDirection direction() {
        return direction;
    }

    public boolean hasDeduplication() {
        return dedupKeyFn != null;
    }

    @Nullable String dedupKey(E entry) {
        return dedupKeyFn == null ? null : dedupKeyFn.apply(entry);
    }

    boolean hasStopWhen() {
        return stopWhen != null;
    }

    boolean shouldStop(E entry) {
        return stopWhen != null && stopWhen.test(entry);
    }

    boolean hasSink() {
        return !routes.isEmpty() || !dispatchers.isEmpty() || !pageWriters.isEmpty() || !entryWriters.isEmpty();
    }

    boolean hasWriters() {
        return !pageWriters.isEmpty() || !entryWriters.isEmpty();
    }

    boolean hasRoutes() {
        return !routes.isEmpty() || !dispatchers.isEmpty();
    }

    void runResetHooks(List<String> resetPartitions) {
        for (Runnable r : resetRunnables) {
            r.run();
        }
        if (!partitionResetHooks.isEmpty()) {
            for (String partition : resetPartitions) {
                for (Consumer<String> hook : partitionResetHooks) {
                    hook.accept(partition);
                }
            }
        }
    }

    List<E> applyFilter(List<E> entries) {
        if (filter == null || entries.isEmpty()) {
            return entries;
        }
        List<E> kept = new ArrayList<>(entries.size());
        for (E entry : entries) {
            if (filter.test(entry)) {
                kept.add(entry);
            }
        }
        return kept;
    }

    List<TaskDraft<?>> routeEntries(String partition, List<E> entries) throws Exception {
        if ((routes.isEmpty() && dispatchers.isEmpty()) || entries.isEmpty()) {
            return List.of();
        }
        List<TaskDraft<?>> drafts = new ArrayList<>(entries.size() * Math.max(1, routes.size() + dispatchers.size()));
        FeedSink sink = dispatchers.isEmpty() ? null : new FeedSink(partition, drafts);
        for (E entry : entries) {
            for (Routing<E> r : routes) {
                drafts.addAll(r.route(entry));
            }
            if (sink != null) {
                for (FeedDispatcher<E> d : dispatchers) {
                    d.dispatch(entry, sink);
                }
            }
        }
        return drafts;
    }

    void writeDirect(List<E> entries, Connection conn) throws Exception {
        if (entries.isEmpty()) {
            return;
        }
        for (PageWriter<E> pw : pageWriters) {
            pw.write(entries, conn);
        }
        if (!entryWriters.isEmpty()) {
            for (E entry : entries) {
                for (EntryWriter<E> ew : entryWriters) {
                    ew.write(entry, conn);
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    <C> CursorSource<E, C> cursorSource() {
        if (source instanceof CursorSource<?, ?> cursors) {
            return (CursorSource<E, C>) cursors;
        }
        throw new UnsupportedOperationException(
            "Feed '" + name + "' uses an AckSource whose position is owned by the broker; it cannot be sought or replayed");
    }

    @SuppressWarnings("unchecked")
    <C> ReverseCursorSource<E, C> reverseCursorSource() {
        if (source instanceof ReverseCursorSource<?, ?> reverse) {
            return (ReverseCursorSource<E, C>) reverse;
        }
        throw new UnsupportedOperationException(
            "Feed '" + name + "' does not implement ReverseCursorSource");
    }

    @SuppressWarnings("unchecked")
    <R> AckSource<E, R> ackSource() {
        return (AckSource<E, R>) source;
    }

    static void checkPartition(String partition) {
        Objects.requireNonNull(partition, "partition");
        if (partition.isBlank() || partition.length() > MAX_PARTITION_LENGTH) {
            throw new IllegalArgumentException(
                "Partition name must be 1.." + MAX_PARTITION_LENGTH + " non-blank characters, not '" + partition + "'");
        }
        if (partition.startsWith(VardeFeeds.REPLAY_LANE_PREFIX)) {
            throw new IllegalArgumentException(
                "Partition name cannot start with '" + VardeFeeds.REPLAY_LANE_PREFIX + "' (reserved for replays): '" + partition + "'");
        }
    }

    @Override
    public String toString() {
        return "Feed[" + name + " -> " + targets.stream().map(TopicRef::name).toList() + "]";
    }
}
