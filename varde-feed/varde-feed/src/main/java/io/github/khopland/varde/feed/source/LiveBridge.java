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
import java.util.concurrent.atomic.AtomicInteger;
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

    private final LiveSource<E> source;
    private final int bufferSize;
    private final Duration waitTime;
    private final Duration takeoverAfter;
    private final Duration idleTimeout;
    private final Clock clock;
    private final String instanceId = UUID.randomUUID().toString();
    private final AtomicInteger opens = new AtomicInteger();
    private final AtomicLong dropped = new AtomicLong();
    private final Map<String, Slot<E>> slots = new ConcurrentHashMap<>();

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
    public void open() throws Exception {
        if (opens.getAndIncrement() == 0) {
            source.open();
        }
    }

    @Override
    public void close() throws Exception {
        if (opens.decrementAndGet() <= 0) {
            opens.set(0);
            for (Slot<E> slot : slots.values()) {
                slot.closeQuietly();
            }
            slots.clear();
            source.close();
        }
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
        evictIdle(now);

        ParsedCursor parsed = ParsedCursor.parse(cursor);
        if (parsed != null && !instanceId.equals(parsed.owner)) {
            if (Duration.between(parsed.at, now).compareTo(takeoverAfter) < 0) {
                Slot<E> existing = slots.remove(partition);
                if (existing != null) {
                    existing.closeQuietly();
                }
                return Page.empty(cursor);
            }
        }

        Slot<E> slot = slots.computeIfAbsent(partition, _ -> new Slot<>(bufferSize, dropped));
        slot.ensureSubscribed(source, partition, now);

        List<E> drained = slot.drain(max, waitTime, now);
        long seq = parsed != null && instanceId.equals(parsed.owner) ? parsed.seq + drained.size() : drained.size();
        String next = instanceId + "|" + seq + "|" + clock.instant().toEpochMilli();
        if (drained.isEmpty()) {
            return Page.last(List.of(), next);
        }
        return Page.of(drained, next, slot.hasMore());
    }

    private void evictIdle(Instant now) {
        slots.entrySet().removeIf(e -> {
            if (Duration.between(e.getValue().lastReadAt(), now).compareTo(idleTimeout) >= 0) {
                e.getValue().closeQuietly();
                return true;
            }
            return false;
        });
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
        private volatile Instant lastReadAt = Instant.EPOCH;
        private @Nullable AutoCloseable handle;

        Slot(int capacity, AtomicLong dropped) {
            this.capacity = capacity;
            this.dropped = dropped;
        }

        void ensureSubscribed(LiveSource<E> source, String partition, Instant now) throws Exception {
            lock.lock();
            try {
                this.lastReadAt = now;
                if (handle == null) {
                    handle = source.subscribe(partition, this::offer);
                }
            } finally {
                lock.unlock();
            }
        }

        private void offer(E item) {
            Objects.requireNonNull(item, "item");
            lock.lock();
            try {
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

        List<E> drain(int max, Duration wait, Instant now) throws InterruptedException {
            lock.lock();
            try {
                this.lastReadAt = now;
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

        Instant lastReadAt() {
            return lastReadAt;
        }

        void closeQuietly() {
            AutoCloseable h;
            lock.lock();
            try {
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
