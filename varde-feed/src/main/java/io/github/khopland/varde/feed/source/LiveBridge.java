package io.github.khopland.varde.feed.source;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads a push-only {@link LiveSource} through a buffer in memory. Delivery is at most once: what comes while no node
 * listens, or overflows the buffer, is lost, and counted by {@link #dropped()} if a node saw it.
 *
 * <p>The cursor names the instance that listens to the partition and when it last read it. Another one leaves the
 * partition alone until that is a while ago, so that a partition stays where it is subscribed.
 */
@Experimental
public final class LiveBridge<E> implements CursorSource<E, String> {

    /** How long a subscription goes unread before it ends. */
    private static final Duration IDLE = Duration.ofMinutes(5);
    private static final Logger log = LoggerFactory.getLogger(LiveBridge.class);

    private final LiveSource<E> source;
    private final int bufferSize;
    private final Duration waitTime;
    private final Duration takeoverAfter;
    private final Clock clock;
    private final String instance = UUID.randomUUID().toString();
    private final AtomicLong dropped = new AtomicLong();
    private final Map<String, Subscription> subscriptions = new HashMap<>();
    private boolean open;

    LiveBridge(LiveSource<E> source, int bufferSize, Duration waitTime, Duration takeoverAfter, Clock clock) {
        if (bufferSize < 1 || waitTime.isNegative() || !takeoverAfter.isPositive()) {
            throw new IllegalArgumentException("buffer must be >= 1, waitTime >= 0 and takeoverAfter > 0, not " + bufferSize
                + ", " + waitTime + " and " + takeoverAfter);
        }
        this.source = Objects.requireNonNull(source, "source");
        this.bufferSize = bufferSize;
        this.waitTime = waitTime;
        this.takeoverAfter = takeoverAfter;
        this.clock = clock;
    }

    /** Buffers 10,000 messages of each partition, waits a second for the first, and takes a partition over after 10 seconds. */
    public static <E> LiveBridge<E> of(LiveSource<E> source) {
        return of(source, 10_000, Duration.ofSeconds(1), Duration.ofSeconds(10));
    }

    /**
     * @param buffer        how many messages of each partition to keep until they are read
     * @param waitTime      how long a read waits for the first message
     * @param takeoverAfter how long after its last read a partition is taken from another instance
     */
    public static <E> LiveBridge<E> of(LiveSource<E> source, int buffer, Duration waitTime, Duration takeoverAfter) {
        return new LiveBridge<>(source, buffer, waitTime, takeoverAfter, Clock.systemUTC());
    }

    /** How many messages were lost because the buffer was full, or another instance took the partition over. */
    public long dropped() {
        return dropped.get();
    }

    @Override
    public List<String> partitions() throws Exception {
        return source.partitions();
    }

    @Override
    public synchronized void open() throws Exception {
        source.open();
        open = true;
    }

    @Override
    public synchronized void close() throws Exception {
        open = false;
        List.copyOf(subscriptions.keySet()).forEach(this::unsubscribe);
        source.close();
    }

    @Override
    public String description() {
        return "Live " + source.description();
    }

    @Override
    public CursorCodec<String> cursors() {
        return CursorCodec.text();
    }

    @Override
    public String beginning(String partition) {
        return "";
    }

    @Override
    public Page<E, String> read(String partition, String cursor, int max) throws Exception {
        String[] last = cursor.split("\\|", -1); // instance, messages read, when
        boolean known = last.length == 3;
        boolean own = known && last[0].equals(instance);
        Duration age = known ? Duration.between(Instant.ofEpochMilli(Long.parseLong(last[2])), clock.instant()) : IDLE;
        if (known && !own && age.compareTo(takeoverAfter) < 0) {
            unsubscribe(partition);
            return Page.empty(cursor);
        }
        Subscription subscription = subscribe(partition);
        List<E> entries = subscription.take(max);
        // The cursor stays if nothing came, except that it says now and then that this instance still reads the partition
        if (entries.isEmpty() && own && age.compareTo(takeoverAfter.dividedBy(2)) < 0) {
            return Page.empty(cursor);
        }
        long read = (own ? Long.parseLong(last[1]) : 0) + entries.size();
        return Page.of(entries, instance + "|" + read + "|" + clock.millis(), !subscription.buffer.isEmpty());
    }

    private synchronized Subscription subscribe(String partition) throws Exception {
        if (!open) {
            throw new IllegalStateException(description() + " is closed");
        }
        Subscription subscription = subscriptions.get(partition);
        if (subscription == null) {
            subscription = new Subscription(partition);
            subscription.handle = source.subscribe(partition, subscription::offer);
            subscriptions.put(partition, subscription);
        }
        subscription.readAt = clock.instant();
        return subscription;
    }

    private synchronized void unsubscribe(String partition) {
        Subscription subscription = subscriptions.remove(partition);
        if (subscription != null && subscription.handle != null) {
            dropped.addAndGet(subscription.buffer.size());
            try {
                subscription.handle.close();
            } catch (Exception e) {
                log.warn("Failed to unsubscribe from {} of {}", partition, description(), e);
            }
        }
    }

    private final class Subscription {
        private final String partition;
        private final BlockingQueue<E> buffer = new LinkedBlockingQueue<>(bufferSize);
        private volatile Instant readAt = clock.instant();
        private @Nullable AutoCloseable handle;

        Subscription(String partition) {
            this.partition = partition;
        }

        /** Keeps the newest messages. Ends the subscription if nothing reads them any more. */
        void offer(E message) {
            while (!buffer.offer(message)) {
                if (buffer.poll() != null) {
                    dropped.incrementAndGet();
                }
            }
            if (Duration.between(readAt, clock.instant()).compareTo(IDLE.plus(waitTime)) > 0) {
                readAt = Instant.MAX; // once
                Thread.startVirtualThread(() -> unsubscribe(partition));
            }
        }

        List<E> take(int max) throws InterruptedException {
            List<E> entries = new ArrayList<>();
            E first = buffer.poll(waitTime.toNanos(), TimeUnit.NANOSECONDS);
            if (first != null) {
                entries.add(first);
                buffer.drainTo(entries, max - 1);
            }
            return entries;
        }
    }
}
