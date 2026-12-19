package io.github.khopland.varde.feed;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.LiveBridge;
import io.github.khopland.varde.feed.source.LiveSource;
import io.github.khopland.varde.feed.source.ReverseCursorSource;

import org.jspecify.annotations.Nullable;

/**
 * Immutable compiled descriptor of a {@link FeedHandler} registered on {@link VardeFeeds}.
 *
 * @param <E> feed entry type
 */
public final class Feed<E> {

    public static final int MAX_NAME_LENGTH = 64;
    public static final int MAX_PARTITION_LENGTH = 120;
    public static final int DEFAULT_PAGE_SIZE = FeedOptions.DEFAULT_PAGE_SIZE;
    public static final Duration DEFAULT_POLL_INTERVAL = FeedOptions.DEFAULT_POLL_INTERVAL;
    public static final int DEFAULT_CONCURRENCY = FeedOptions.DEFAULT_CONCURRENCY;

    static final String TOPIC_PREFIX = "feed.";
    private static final String NO_STAGING = "in a FeedHandler, whose entries commit before the poll task does: "
        + "write on ctx.connection()";
    private static final Pattern NAME_PATTERN = Pattern.compile("[a-z0-9][a-z0-9_-]{0," + (MAX_NAME_LENGTH - 1) + "}");
    private static final Set<Class<?>> FEED_SPI_BASES = Set.of(FeedHandler.class);

    private static final Duration DEDUP_REFRESH = Duration.ofDays(1);

    private final String name;
    private final String topicName;
    private final FeedHandler<E> handler;
    private final FeedSource source;
    private final FeedOptions options;
    private final FeedDirection direction;
    private final boolean hasDeduplication;
    private final boolean hasStopWhen;

    private Feed(
        String name,
        FeedHandler<E> handler,
        FeedSource source,
        FeedOptions options,
        FeedDirection direction,
        boolean hasDeduplication,
        boolean hasStopWhen
    ) {
        this.name = name;
        this.topicName = TOPIC_PREFIX + name;
        this.handler = handler;
        this.source = source;
        this.options = options;
        this.direction = direction;
        this.hasDeduplication = hasDeduplication;
        this.hasStopWhen = hasStopWhen;
    }

    /** Resolves the persisted feed name for a {@link FeedHandler} class. */
    static String resolveName(Class<?> handlerClass) {
        String name = SpecResolver.resolveName(
            Objects.requireNonNull(handlerClass, "handlerClass"),
            FeedHandler.class,
            FEED_SPI_BASES
        );
        return checkName(name, handlerClass.getName());
    }

    static String checkName(String name, Object from) {
        if (!NAME_PATTERN.matcher(name).matches()) {
            throw new IllegalArgumentException(
                "Feed name must match [a-z0-9][a-z0-9_-]{0," + (MAX_NAME_LENGTH - 1) + "}, not '" + name
                    + "' (from " + from + ")");
        }
        return name;
    }

    /** Compiles and validates a {@link FeedHandler} with resolved {@link FeedOptions}. */
    @SuppressWarnings("unchecked")
    static <E> Feed<E> compile(String name, FeedHandler<E> handler, FeedOptions options) {
        Objects.requireNonNull(handler, "handler");
        Objects.requireNonNull(options, "options");

        FeedSource rawSource = Objects.requireNonNull(handler.source(),
            "FeedHandler '" + name + "' returned null from source()");
        FeedSource effectiveSource;
        if (rawSource instanceof CursorSource<?, ?> || rawSource instanceof AckSource<?, ?>) {
            effectiveSource = rawSource;
        } else if (rawSource instanceof LiveSource<?> live) {
            effectiveSource = LiveBridge.builder((LiveSource<E>) live).build();
        } else {
            throw new IllegalArgumentException(
                "Feed '" + name + "' source must implement CursorSource, AckSource, or LiveSource: "
                    + rawSource.getClass().getName());
        }

        boolean ack = effectiveSource instanceof AckSource<?, ?>;
        FeedDirection direction = Objects.requireNonNull(handler.direction(),
            "FeedHandler '" + name + "' returned null from direction()");
        if (direction != FeedDirection.FORWARD && ack) {
            throw new IllegalStateException(
                "Feed '" + name + "' reads an AckSource and only supports FeedDirection.FORWARD");
        }
        if (direction.startsBackward() && !(effectiveSource instanceof ReverseCursorSource<?, ?>)) {
            throw new IllegalStateException(
                "Feed '" + name + "' requires a ReverseCursorSource for direction " + direction);
        }
        if (options.poisonPolicy() == PoisonPolicy.DEAD_LETTER && handler instanceof RelayHandler<?>) {
            throw new IllegalStateException(
                "Feed '" + name + "' is a sink relay, which can't dead-letter an entry");
        }

        Class<?> unwrapped = SpecResolver.unwrapProxy(handler.getClass());
        boolean isJdkProxy = Proxy.isProxyClass(unwrapped);
        boolean overridesEntry = isJdkProxy || overridesMethod(unwrapped, "onEntry", Object.class, FeedContext.class);
        boolean overridesPage = isJdkProxy || overridesMethod(unwrapped, "onPage", List.class, FeedContext.class);
        if (!overridesEntry && !overridesPage) {
            throw new IllegalStateException(
                "FeedHandler '" + name + "' (" + unwrapped.getName()
                    + ") must override onEntry(entry, ctx) or onPage(entries, ctx)");
        }
        boolean hasDedup = !isJdkProxy && overridesMethod(unwrapped, "dedupKey", Object.class);
        boolean hasStop = !isJdkProxy && overridesMethod(unwrapped, "stopWhen", Object.class);
        if (hasStop && ack) {
            throw new IllegalStateException(
                "Feed '" + name + "' reads an AckSource and does not support stopWhen");
        }

        return new Feed<>(name, handler, effectiveSource, options, direction, hasDedup, hasStop);
    }

    private static boolean overridesMethod(Class<?> type, String methodName, Class<?>... paramTypes) {
        try {
            return type.getMethod(methodName, paramTypes).getDeclaringClass() != FeedHandler.class;
        } catch (NoSuchMethodException e) {
            return false;
        }
    }

    public String name() {
        return name;
    }

    public String topicName() {
        return topicName;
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

    /** How long after an entry was last seen its deduplication key is kept. */
    public Duration dedupRetention() {
        return options.dedupRetention();
    }

    public DedupScope dedupScope() {
        return options.dedupScope();
    }

    public FeedHealthOnError healthOnError() {
        return options.healthOnError();
    }

    public Duration healthGracePeriod() {
        return options.healthGracePeriod();
    }

    public int maxConsecutiveFailures() {
        return options.maxConsecutiveFailures();
    }

    /** How long a key goes unrefreshed while its entry is still seen, so that seeing it isn't a write each time. */
    Duration dedupRefresh() {
        Duration half = dedupRetention().dividedBy(2);
        return half.compareTo(DEDUP_REFRESH) < 0 ? half : DEDUP_REFRESH;
    }

    public @Nullable Boolean startPaused() {
        return options.startPaused();
    }

    public FeedHealthOnPause healthOnPause() {
        return options.healthOnPause();
    }

    public Duration pauseGracePeriod() {
        return options.pauseGracePeriod();
    }

    public FeedDirection direction() {
        return direction;
    }

    public boolean hasDeduplication() {
        return hasDeduplication;
    }

    FeedHandler<E> handler() {
        return handler;
    }

    @Nullable String dedupKey(E entry) {
        return hasDeduplication ? handler.dedupKey(entry) : null;
    }

    boolean hasStopWhen() {
        return hasStopWhen;
    }

    boolean shouldStop(E entry) {
        return hasStopWhen && handler.stopWhen(entry);
    }

    boolean shouldStopOnError(Exception error, int consecutiveFailures) {
        if (options.maxConsecutiveFailures() > 0 && consecutiveFailures >= options.maxConsecutiveFailures()) {
            return true;
        }
        return handler.stopOnError(error, consecutiveFailures);
    }

    List<E> applyFilter(List<E> entries) throws Exception {
        if (entries.isEmpty()) {
            return entries;
        }
        List<E> kept = handler.filterPage(List.copyOf(entries));
        return kept == null ? List.of() : kept;
    }

    void processPage(List<E> entries, FeedContext ctx) throws Exception {
        if (entries.isEmpty()) {
            return;
        }
        TopicScope.callWithoutStaging(NO_STAGING, () -> {
            handler.onPage(entries, ctx);
            return null;
        });
    }

    void handleDeadLetter(E entry, Exception error, FeedContext ctx) throws Exception {
        TopicScope.callWithoutStaging(NO_STAGING, () -> {
            handler.onDeadLetter(entry, error, ctx);
            return null;
        });
    }

    /** True for the feed of a {@link FeedSink}, which sends events instead of handling entries. */
    boolean isRelay() {
        return handler instanceof RelayHandler<?>;
    }

    /** Where a new partition starts: at the latest cursor rather than the beginning. */
    boolean startsAtLatest() {
        return direction.startsBackward() || (handler instanceof RelayHandler<?> relay && relay.startsAtLatest());
    }

    /** Sends a relay's events. Runs before the transaction that moves the cursor; does nothing for other feeds. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    void sendIfRelay(List<E> entries) throws Exception {
        if (!entries.isEmpty() && handler instanceof RelayHandler relay) {
            relay.send(entries);
        }
    }

    void runResetHooks(List<String> resetPartitions) {
        for (String partition : resetPartitions) {
            handler.onReset(partition);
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
        return "Feed[" + name + "]";
    }
}
