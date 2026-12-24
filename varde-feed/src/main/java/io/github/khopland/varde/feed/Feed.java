package io.github.khopland.varde.feed;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.engine.EngineSupport;
import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.LiveBridge;
import io.github.khopland.varde.feed.source.LiveSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import io.github.khopland.varde.feed.source.SeeksToLatest;
import io.github.khopland.varde.feed.source.TimeSeekable;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link FeedHandler} registered on {@link VardeFeeds}, with its options resolved.
 *
 * @param <E> feed entry type
 */
@Experimental
public final class Feed<E> {

    public static final int MAX_NAME_LENGTH = 64;
    public static final int MAX_PARTITION_LENGTH = 120;

    static final TypeRef<String> POLL_PAYLOAD = TypeRef.of(String.class);
    private static final String NO_STAGING = "in a FeedHandler, whose entries commit before the poll task does: "
        + "write on ctx.connection()";
    private static final Pattern NAME_PATTERN = Pattern.compile("[a-z0-9][a-z0-9_-]{0," + (MAX_NAME_LENGTH - 1) + "}");
    private static final Duration DEDUP_REFRESH = Duration.ofDays(1);
    /** How long a status waits for the sources to say how far behind the feeds are, and how many it asks at once. */
    static final Duration LAG_TIMEOUT = Duration.ofSeconds(5);
    private static final int LAG_READERS = 4;
    private static final Logger log = LoggerFactory.getLogger(Feed.class);

    private final String name;
    private final FeedHandler<E> handler;
    private final FeedSource source;
    private final FeedOptions options;
    private final FeedDirection direction;
    private final boolean deduplicates;
    private final boolean stops;

    @SuppressWarnings("unchecked")
    Feed(String name, FeedHandler<E> handler, FeedOptions options) {
        this.name = name;
        this.handler = handler;
        this.options = options;
        FeedSource declared = Objects.requireNonNull(handler.source(), "FeedHandler '" + name + "' returned null from source()");
        this.source = declared instanceof LiveSource<?> live ? LiveBridge.of((LiveSource<E>) live) : declared;
        this.direction = Objects.requireNonNull(handler.direction(), "FeedHandler '" + name + "' returned null from direction()");
        Class<?> type = SpecResolver.unwrapProxy(handler.getClass());
        this.deduplicates = overrides(type, "dedupKey", Object.class);
        this.stops = overrides(type, "stopWhen", Object.class);
        if (!acknowledged() && !(source instanceof CursorSource<?, ?>)) {
            throw new IllegalArgumentException("Feed '" + name + "' source must implement CursorSource, AckSource, or LiveSource: "
                + source.getClass().getName());
        }
        check(direction == FeedDirection.FORWARD || !acknowledged(), "reads an AckSource and only supports FeedDirection.FORWARD");
        check(!direction.startsBackward() || source.supports(ReverseCursorSource.class),
            "requires a ReverseCursorSource for direction " + direction);
        check(options.poisonPolicy() != PoisonPolicy.DEAD_LETTER || !isRelay(), "is a sink relay, which can't dead-letter an entry");
        check(!stops || !acknowledged(), "reads an AckSource and does not support stopWhen");
        check(Proxy.isProxyClass(type) || overrides(type, "onEntry", Object.class, FeedContext.class)
                || overrides(type, "onPage", List.class, FeedContext.class),
            "must override onEntry(entry, ctx) or onPage(entries, ctx) in " + type.getName());
    }

    private void check(boolean ok, String problem) {
        if (!ok) {
            throw new IllegalStateException("Feed '" + name + "' " + problem);
        }
    }

    private static boolean overrides(Class<?> type, String method, Class<?>... parameters) {
        try {
            return !Proxy.isProxyClass(type) && type.getMethod(method, parameters).getDeclaringClass() != FeedHandler.class;
        } catch (NoSuchMethodException e) {
            // Every handler has the methods of FeedHandler, so this is a native image that was not told to keep them
            throw new VardeSetupException("This native image can't see which methods " + type.getName() + " has.",
                "Register the class for reflection, for example with @RegisterReflection. A FeedHandler that is a bean of its own"
                    + " type needs nothing.", e);
        }
    }

    /** Resolves the persisted feed name for a {@link FeedHandler} class. */
    static String resolveName(Class<?> handlerClass) {
        return checkName(SpecResolver.resolveName(Objects.requireNonNull(handlerClass, "handlerClass"), FeedHandler.class,
            Set.of(FeedHandler.class)), handlerClass.getName());
    }

    static String checkName(String name, Object from) {
        if (!NAME_PATTERN.matcher(name).matches()) {
            throw new IllegalArgumentException("Feed name must match " + NAME_PATTERN + ", not '" + name + "' (from " + from + ")");
        }
        return name;
    }

    static String checkPartition(String partition) {
        if (Objects.requireNonNull(partition, "partition").isBlank() || partition.length() > MAX_PARTITION_LENGTH) {
            throw new IllegalArgumentException(
                "Partition name must be 1.." + MAX_PARTITION_LENGTH + " non-blank characters, not '" + partition + "'");
        }
        if (partition.startsWith(VardeFeeds.REPLAY_LANE_PREFIX)) {
            throw new IllegalArgumentException("Partition name cannot start with '" + VardeFeeds.REPLAY_LANE_PREFIX
                + "' (reserved for replays): '" + partition + "'");
        }
        return partition;
    }

    public String name() {
        return name;
    }

    /** The topic whose tasks poll this feed; a task's identifier is the partition. */
    public String topicName() {
        return topicName(name);
    }

    static String topicName(String feed) {
        return "feed." + feed;
    }

    public FeedSource source() {
        return source;
    }

    public FeedOptions options() {
        return options;
    }

    public FeedDirection direction() {
        return direction;
    }

    /** Whether a partition is read backward, given whether its first backward scan is done. */
    boolean readsBackward(boolean scanned) {
        return direction.startsBackward() && (direction != FeedDirection.BACKWARD_THEN_FORWARD || !scanned);
    }

    /** True for a feed from an {@link AckSource}, whose broker keeps the position. */
    public boolean acknowledged() {
        return source instanceof AckSource<?, ?>;
    }

    /** True if the handler gives entries a {@link FeedHandler#dedupKey}. */
    public boolean deduplicates() {
        return deduplicates;
    }

    // -------------------------------------------------------------------------
    // Handling entries
    // -------------------------------------------------------------------------

    @Nullable String dedupKey(E entry) {
        return handler.dedupKey(entry);
    }

    /** How long a key goes unrefreshed while its entry is still seen, or null if keys last for a run only. */
    @Nullable Duration dedupRefresh() {
        Duration half = options.dedupRetention().dividedBy(2);
        return options.dedupScope() == DedupScope.RUN ? null : half.compareTo(DEDUP_REFRESH) < 0 ? half : DEDUP_REFRESH;
    }

    /** The entries before the first that ends the pass. */
    List<E> untilStop(List<E> entries) {
        for (int i = 0; stops && i < entries.size(); i++) {
            if (handler.stopWhen(entries.get(i))) {
                return entries.subList(0, i);
            }
        }
        return entries;
    }

    boolean shouldStopOnError(Exception error, int consecutiveFailures) {
        return (options.maxConsecutiveFailures() > 0 && consecutiveFailures >= options.maxConsecutiveFailures())
            || handler.stopOnError(error, consecutiveFailures);
    }

    List<E> filter(List<E> entries) throws Exception {
        return entries.isEmpty() ? entries : Objects.requireNonNullElse(handler.filterPage(List.copyOf(entries)), List.of());
    }

    void handle(List<E> entries, FeedContext ctx) throws Exception {
        TopicScope.callWithoutStaging(NO_STAGING, () -> {
            handler.onPage(entries, ctx);
            return null;
        });
    }

    void deadLetter(E entry, Exception error, FeedContext ctx) throws Exception {
        TopicScope.callWithoutStaging(NO_STAGING, () -> {
            handler.onDeadLetter(entry, error, ctx);
            return null;
        });
    }

    void onReset(String partition) {
        handler.onReset(partition);
    }

    /** True for the feed of a {@link FeedSink}, which sends events instead of handling entries. */
    boolean isRelay() {
        return handler instanceof RelayHandler<?>;
    }

    /** Sends a relay's events. Runs before the transaction that moves the cursor; does nothing for other feeds. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    void sendIfRelay(List<E> entries) throws Exception {
        if (!entries.isEmpty() && handler instanceof RelayHandler relay) {
            relay.send(entries);
        }
    }

    /** The task that polls {@code partition}, or merges into the one waiting to. */
    TaskDraft<String> poll(String partition, Duration delay) {
        TaskDraft.Builder<String> poll = TaskDraft.builderInternal(topicName(), POLL_PAYLOAD, partition).coalesce();
        return (delay.isZero() ? poll : poll.delay(delay)).build();
    }

    // -------------------------------------------------------------------------
    // The source and its positions
    // -------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    <T> T source(Class<? super T> capability) {
        if (!source.supports(capability)) {
            throw new UnsupportedOperationException("Feed '" + name + "' " + (acknowledged()
                ? "uses an AckSource whose position is owned by the broker; it cannot be sought or replayed"
                : "does not implement " + capability.getSimpleName()));
        }
        return (T) source;
    }

    <C> CursorSource<E, C> cursorSource() {
        return source(CursorSource.class);
    }

    List<String> partitions() {
        try {
            return source.partitions().stream().map(Feed::checkPartition).toList();
        } catch (RuntimeException e) {
            throw e;
        } catch (Throwable t) {
            throw new VardeException("Failed to list partitions for feed '" + name + "'", EngineSupport.asException(t));
        }
    }

    /** The cursor of a position; {@link Position#CURRENT} is where a partition that isn't there yet will start. */
    <C> String locate(String partition, Position position) {
        CursorSource<E, C> cursors = cursorSource();
        CursorCodec<C> codec = cursors.cursors();
        if (position instanceof Position.Cursor at) {
            codec.decode(checkLength(at.cursor()));
            return at.cursor();
        }
        try {
            return position instanceof Position.Time at ? encode(codec, this.<TimeSeekable<C>>source(TimeSeekable.class).at(partition, at.time()))
                : position.equals(Position.BEGINNING) ? encode(codec, cursors.beginning(partition))
                : position.equals(Position.LATEST) ? encode(codec, this.<SeeksToLatest<C>>source(SeeksToLatest.class).latest(partition))
                : Objects.requireNonNull(start(partition).cursor());
        } catch (UnsupportedOperationException e) {
            throw e;
        } catch (Throwable t) {
            throw new VardeException("Failed to find the " + position + " position of " + name + "/" + partition,
                EngineSupport.asException(t));
        }
    }

    static <C> String encode(CursorCodec<C> codec, C cursor) {
        return checkLength(codec.encode(cursor));
    }

    private static String checkLength(String cursor) {
        if (cursor.length() > CursorCodec.MAX_LENGTH) {
            throw new IllegalArgumentException(
                "Cursor exceeds max length " + CursorCodec.MAX_LENGTH + " (" + cursor.length() + ")");
        }
        return cursor;
    }

    /** Where a new or reset partition starts. */
    FeedStore.Start start(String partition) {
        if (acknowledged()) {
            return new FeedStore.Start(name, partition, null, null, null, false, null, null);
        }
        boolean backward = direction.startsBackward();
        String at = locate(partition,
            backward || (handler instanceof RelayHandler<?> relay && relay.startAt() == StartAt.LATEST) ? Position.LATEST : Position.BEGINNING);
        return new FeedStore.Start(name, partition, at, null, backward ? at : null, false, null, null);
    }

    /**
     * Where a sought partition goes on. {@link FeedDirection#BACKWARD_THEN_FORWARD} reads forward from there, without its
     * backward scan, and for {@link FeedDirection#BACKWARD} it is how far down the next burst reads.
     */
    FeedStore.Start from(String partition, String cursor) {
        boolean bursts = direction == FeedDirection.BACKWARD;
        return new FeedStore.Start(name, partition, cursor, bursts ? cursor : null, null,
            bursts || direction == FeedDirection.BACKWARD_THEN_FORWARD, null, null);
    }

    /** A replay from one cursor to another. */
    <C> FeedStore.Start replay(String id, String partition, String from, String to) {
        Bounded<E, C> order = source(Bounded.class);
        CursorCodec<C> codec = this.<C>cursorSource().cursors();
        if (order.compare(partition, codec.decode(from), codec.decode(to)) > 0) {
            throw new IllegalArgumentException("A replay can't go from " + from + " back to " + to);
        }
        if (isRelay() && order.compare(partition, codec.decode(from), codec.decode(locate(partition, Position.BEGINNING))) < 0) {
            throw new IllegalArgumentException("Events after " + from + " were deleted by the published feed's retention; the oldest cursor left is "
                + locate(partition, Position.BEGINNING));
        }
        return new FeedStore.Start(name, VardeFeeds.REPLAY_LANE_PREFIX + id, from, from, to, false, partition, null);
    }

    <C> PeekPage<E> peek(String partition, String cursor, int max, boolean backward) {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        CursorSource<E, C> cursors = cursorSource();
        @Nullable ReverseCursorSource<E, C> reverse = backward ? source(ReverseCursorSource.class) : null;
        C from = cursors.cursors().decode(checkLength(cursor));
        try {
            Page<E, C> page = reverse != null ? reverse.readBackward(partition, from, max) : cursors.read(partition, from, max);
            return new PeekPage<>(name, partition, cursor, page.entries(), encode(cursors.cursors(), page.next()), page.more());
        } catch (Exception e) {
            throw new VardeException("Failed to peek at " + name + "/" + partition, e);
        }
    }

    /**
     * The status of feeds in these rows, of which the first of a feed is its own. It asks the sources for the lags, a few
     * at once, and leaves out those of one that takes too long.
     */
    static List<FeedStatus> statuses(Collection<? extends Feed<?>> feeds, List<FeedRow> rows, Duration lagTimeout) {
        Map<String, List<FeedRow>> byFeed = rows.stream().collect(Collectors.groupingBy(FeedRow::feed));
        Map<Long, Long> lags = new ConcurrentHashMap<>();
        long end = System.nanoTime() + lagTimeout.toNanos();
        ExecutorService threads = Executors.newFixedThreadPool(LAG_READERS, Thread.ofVirtual().factory());
        try {
            threads.invokeAll(feeds.stream().map(feed -> Executors.callable(() -> {
                for (FeedRow row : byFeed.getOrDefault(feed.name(), List.of())) {
                    Long lag = row.isPartition() && System.nanoTime() - end < 0 ? feed.lag(row.partition(), row.cursor()) : null;
                    if (lag != null) {
                        lags.put(row.id(), lag);
                    }
                }
            })).toList(), lagTimeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            threads.shutdownNow();
        }
        return feeds.stream().map(feed -> feed.status(byFeed.getOrDefault(feed.name(), List.of()), lags)).toList();
    }

    FeedStatus status(List<FeedRow> rows, Map<Long, Long> lags) {
        FeedRow self = rows.isEmpty() ? null : rows.getFirst();
        Instant pausedAt = self != null ? self.pausedAt() : null;
        return new FeedStatus(name, pausedAt != null, pausedAt, self != null ? self.pausedReason() : null,
            self != null ? self.pausedBy() : null, direction, deduplicates(),
            rows.stream().filter(FeedRow::isPartition).map(row -> row.status(lags.get(row.id()))).toList());
    }

    /** How many entries come after {@code cursor}, or null if the source doesn't tell. */
    <C> @Nullable Long lag(String partition, @Nullable String cursor) {
        if (cursor == null || !source.supports(Lag.class)) {
            return null;
        }
        try {
            return this.<Lag<C>>source(Lag.class).behind(partition, this.<C>cursorSource().cursors().decode(cursor));
        } catch (Exception e) {
            log.debug("Failed to read the lag of {}/{}", name, partition, e);
            return null;
        }
    }

    @Override
    public String toString() {
        return "Feed[" + name + "]";
    }
}
