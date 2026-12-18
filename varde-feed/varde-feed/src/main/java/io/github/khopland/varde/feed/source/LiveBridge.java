package io.github.khopland.varde.feed.source;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import org.jspecify.annotations.Nullable;

/**
 * Adapts a push-only {@link LiveSource} to a {@link CursorSource} using a bounded per-partition
 * buffer. Delivery is at-most-once: messages arriving while no node listens, or overflowing the
 * buffer, are dropped (counted by {@link #dropped()}).
 */
public final class LiveBridge<E> implements CursorSource<E, String> {

    public static final int DEFAULT_BUFFER = 10_000;
    public static final Duration DEFAULT_WAIT_TIME = Duration.ofSeconds(1);
    public static final Duration DEFAULT_TAKEOVER_AFTER = Duration.ofSeconds(10);
    public static final Duration DEFAULT_IDLE_TIMEOUT = Duration.ofMinutes(5);

    private static final long MIN_EVICTION_INTERVAL_MS = 10;
    private static final long MAX_EVICTION_INTERVAL_MS = 60_000;

    private final LiveSource<E> source;
    private final int bufferSize;
    private final Duration waitTime;
    private final Duration takeoverAfter;
    private final Duration idleTimeout;
    private final Clock clock;
    private final String instanceId = UUID.randomUUID().toString();
    private final AtomicLong dropped = new AtomicLong();
    private final Map<String, Slot<E>> slots = new ConcurrentHashMap<>();
    private int opens;
    private @Nullable Thread evictor;
    private volatile boolean closed;

    private LiveBridge(Builder<E> b) {
        this.source = b.source;
        this.bufferSize = b.bufferSize;
        this.waitTime = b.waitTime;
        this.takeoverAfter = b.takeoverAfter;
        this.idleTimeout = b.idleTimeout;
        this.clock = b.clock;
    }

    public static <E> Builder<E> builder(LiveSource<E> source) {
        return new Builder<>(source);
    }

    /** Number of messages dropped due to buffer overflow or subscription handover. */
    public long dropped() {
        return dropped.get();
    }

    @Override
    public List<String> partitions() throws Exception {
        return source.partitions();
    }

    @Override
    public synchronized void open() throws Exception {
        if (opens == 0) {
            source.open();
            closed = false;
            evictor = Thread.ofVirtual().name("varde-live-evictor").start(this::evictUntilInterrupted);
        }
        opens++;
    }

    @Override
    public synchronized void close() throws Exception {
        if (opens > 1) {
            opens--;
            return;
        }
        opens = 0;
        closed = true;
        Thread thread = evictor;
        evictor = null;
        if (thread != null) {
            thread.interrupt();
        }
        slots.values().removeIf(slot -> {
            slot.closeQuietly();
            return true;
        });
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
        Objects.requireNonNull(partition, "partition");
        Objects.requireNonNull(cursor, "cursor");
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }

        Instant now = clock.instant();
        ParsedCursor parsed = ParsedCursor.parse(cursor);
        ParsedCursor own = parsed != null && instanceId.equals(parsed.owner) ? parsed : null;
        if (parsed != null && own == null && Duration.between(parsed.at, now).compareTo(takeoverAfter) < 0) {
            Slot<E> existing = slots.remove(partition);
            if (existing != null) {
                existing.closeQuietly();
            }
            return Page.empty(cursor);
        }

        Slot<E> slot = subscribed(partition, now);
        List<E> drained;
        try {
            drained = slot.drain(max, waitTime);
        } finally {
            slot.endRead(clock.instant());
        }
        Instant at = clock.instant();
        // Nothing came, so there is nothing to commit: the cursor stays as it is, except that it has to
        // say now and then that this instance still reads the partition, or another one takes it over.
        if (drained.isEmpty() && own != null && Duration.between(own.at, at).compareTo(takeoverAfter.dividedBy(2)) < 0) {
            return Page.empty(cursor);
        }
        long seq = (own != null ? own.seq : 0) + drained.size();
        String next = instanceId + "|" + seq + "|" + at.toEpochMilli();
        return drained.isEmpty() ? Page.last(List.of(), next) : Page.of(drained, next, slot.hasMore());
    }

    /** The partition's slot, subscribed and marked as being read. */
    private Slot<E> subscribed(String partition, Instant now) throws Exception {
        while (true) {
            Slot<E> slot = slots.computeIfAbsent(partition, _ -> new Slot<>(bufferSize, dropped, now));
            if (slot.beginRead(source, partition, now)) {
                if (closed) {
                    // Closed meanwhile, perhaps before this slot was there to be closed with the others.
                    slots.remove(partition, slot);
                    slot.closeQuietly();
                    throw new IllegalStateException(description() + " is closed");
                }
                return slot;
            }
            slots.remove(partition, slot); // evicted between the two
        }
    }

    /** Ends the subscriptions of partitions this instance no longer reads, whether or not it reads any other. */
    private void evictUntilInterrupted() {
        long half = idleTimeout.toMillis() / 2;
        long interval = Math.clamp(half, MIN_EVICTION_INTERVAL_MS, MAX_EVICTION_INTERVAL_MS);
        while (!Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(interval);
            } catch (InterruptedException e) {
                return;
            }
            Instant now = clock.instant();
            slots.values().removeIf(slot -> slot.closeIfIdle(now, idleTimeout));
        }
    }

    private record ParsedCursor(String owner, long seq, Instant at) {
        static @Nullable ParsedCursor parse(String raw) {
            if (raw.isEmpty()) {
                return null;
            }
            String[] parts = raw.split("\\|", 3);
            if (parts.length != 3) {
                return null;
            }
            try {
                return new ParsedCursor(parts[0], Long.parseLong(parts[1]), Instant.ofEpochMilli(Long.parseLong(parts[2])));
            } catch (NumberFormatException e) {
                return null;
            }
        }
    }

    private static final class Slot<E> {
        private final int capacity;
        private final AtomicLong dropped;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition notEmpty = lock.newCondition();
        private final Deque<E> buffer = new ArrayDeque<>();
        private Instant lastReadAt;
        private int reading;
        private boolean closed;
        private @Nullable AutoCloseable handle;

        Slot(int capacity, AtomicLong dropped, Instant now) {
            this.capacity = capacity;
            this.dropped = dropped;
            this.lastReadAt = now;
        }

        /** Subscribes unless it is already; false if the slot was closed, and another has to take its place. */
        boolean beginRead(LiveSource<E> source, String partition, Instant now) throws Exception {
            lock.lock();
            try {
                if (closed) {
                    return false;
                }
                if (handle == null) {
                    handle = source.subscribe(partition, this::offer);
                }
                lastReadAt = now;
                reading++;
                return true;
            } finally {
                lock.unlock();
            }
        }

        void endRead(Instant now) {
            lock.lock();
            try {
                reading--;
                lastReadAt = now;
            } finally {
                lock.unlock();
            }
        }

        private void offer(E item) {
            Objects.requireNonNull(item, "item");
            lock.lock();
            try {
                if (closed) {
                    dropped.incrementAndGet();
                    return;
                }
                if (buffer.size() >= capacity) {
                    buffer.pollFirst();
                    dropped.incrementAndGet();
                }
                buffer.addLast(item);
                notEmpty.signal();
            } finally {
                lock.unlock();
            }
        }

        List<E> drain(int max, Duration wait) throws InterruptedException {
            lock.lock();
            try {
                long remainingNanos = wait.toNanos();
                while (buffer.isEmpty() && remainingNanos > 0) {
                    remainingNanos = notEmpty.awaitNanos(remainingNanos);
                }
                if (buffer.isEmpty()) {
                    return List.of();
                }
                List<E> out = new ArrayList<>(Math.min(max, buffer.size()));
                while (out.size() < max && !buffer.isEmpty()) {
                    out.add(buffer.pollFirst());
                }
                return out;
            } finally {
                lock.unlock();
            }
        }

        boolean hasMore() {
            lock.lock();
            try {
                return !buffer.isEmpty();
            } finally {
                lock.unlock();
            }
        }

        /** Closes the slot if it is not being read, and hasn't been for {@code timeout}; true if so. */
        boolean closeIfIdle(Instant now, Duration timeout) {
            lock.lock();
            try {
                if (reading > 0 || Duration.between(lastReadAt, now).compareTo(timeout) < 0) {
                    return false;
                }
                closed = true;
            } finally {
                lock.unlock();
            }
            closeQuietly();
            return true;
        }

        void closeQuietly() {
            AutoCloseable h;
            lock.lock();
            try {
                closed = true;
                h = handle;
                handle = null;
                dropped.addAndGet(buffer.size());
                buffer.clear();
            } finally {
                lock.unlock();
            }
            if (h != null) {
                try {
                    h.close();
                } catch (Exception ignored) {
                    // Best-effort close on handover or shutdown.
                }
            }
        }
    }

    public static final class Builder<E> {
        private final LiveSource<E> source;
        private int bufferSize = DEFAULT_BUFFER;
        private Duration waitTime = DEFAULT_WAIT_TIME;
        private Duration takeoverAfter = DEFAULT_TAKEOVER_AFTER;
        private Duration idleTimeout = DEFAULT_IDLE_TIMEOUT;
        private Clock clock = Clock.systemUTC();

        private Builder(LiveSource<E> source) {
            this.source = Objects.requireNonNull(source, "source");
        }

        public Builder<E> buffer(int capacity) {
            if (capacity < 1) {
                throw new IllegalArgumentException("buffer capacity must be >= 1, not " + capacity);
            }
            this.bufferSize = capacity;
            return this;
        }

        public Builder<E> waitTime(Duration waitTime) {
            Objects.requireNonNull(waitTime, "waitTime");
            if (waitTime.isNegative()) {
                throw new IllegalArgumentException("waitTime must be >= 0");
            }
            this.waitTime = waitTime;
            return this;
        }

        public Builder<E> takeoverAfter(Duration takeoverAfter) {
            Objects.requireNonNull(takeoverAfter, "takeoverAfter");
            if (takeoverAfter.isNegative() || takeoverAfter.isZero()) {
                throw new IllegalArgumentException("takeoverAfter must be > 0");
            }
            this.takeoverAfter = takeoverAfter;
            return this;
        }

        public Builder<E> idleTimeout(Duration idleTimeout) {
            Objects.requireNonNull(idleTimeout, "idleTimeout");
            if (idleTimeout.isNegative() || idleTimeout.isZero()) {
                throw new IllegalArgumentException("idleTimeout must be > 0");
            }
            this.idleTimeout = idleTimeout;
            return this;
        }

        public Builder<E> clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        public LiveBridge<E> build() {
            return new LiveBridge<>(this);
        }
    }
}
