package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import javax.sql.DataSource;

/**
 * Remembers which database calls had to wait for a connection lately because the pool had none to spare. A wait for Postgres
 * itself, which can't be reached or lets nobody in, is not that. A call that gets a connection at once costs next to nothing.
 */
final class ConnectionWaits {

    /** A wait that is worth telling about. */
    static final Duration LONG = Duration.ofSeconds(1);
    /** Shorter wait threshold tracked for real-time backpressure signals when the pool is full. */
    static final Duration SPIKE = Duration.ofMillis(50);
    static final Duration MEMORY = Duration.ofMinutes(5);
    private static final int MOST = 1_000;
    private static final int MOST_SPIKES = 64;

    private record Wait(long endNanos, long nanos) {}

    private final DataSource pool;
    private final LongSupplier nanoTime;
    /** When each call that waits now began to. */
    private final Map<Object, Long> waiting = new ConcurrentHashMap<>();
    private final Deque<Wait> ended = new ArrayDeque<>();
    private final Deque<Wait> spikes = new ArrayDeque<>();

    ConnectionWaits(DataSource pool) {
        this(pool, System::nanoTime);
    }

    ConnectionWaits(DataSource pool, LongSupplier nanoTime) {
        this.pool = pool;
        this.nanoTime = nanoTime;
    }

    /** @param calls how many calls waited for {@link #LONG} or more within {@link #MEMORY}, those that still wait among them */
    record Recent(int calls, int now, Duration longest) {}

    Connection connect(DataSource dataSource) throws SQLException {
        Object call = new Object();
        long start = nanoTime.getAsLong();
        waiting.put(call, start);
        try {
            return dataSource.getConnection();
        } finally {
            waiting.remove(call);
            long end = nanoTime.getAsLong();
            long elapsed = end - start;
            if (elapsed >= SPIKE.toNanos() && !PoolInfo.hasRoom(pool)) {
                Wait wait = new Wait(end, elapsed);
                rememberSpike(wait);
                if (elapsed >= LONG.toNanos()) {
                    remember(wait);
                }
            }
        }
    }

    private synchronized void remember(Wait wait) {
        if (ended.size() == MOST) {
            ended.removeFirst();
        }
        ended.addLast(wait);
    }

    private synchronized void rememberSpike(Wait wait) {
        if (spikes.size() == MOST_SPIKES) {
            spikes.removeFirst();
        }
        spikes.addLast(wait);
    }

    /** Longest wait of at least {@link #SPIKE} observed within {@code window} while the pool had no room. */
    synchronized Duration longestWaitWithin(Duration window) {
        long now = nanoTime.getAsLong();
        long cutoff = window.toNanos();
        spikes.removeIf(wait -> now - wait.endNanos > cutoff);
        long longest = 0L;
        for (Wait wait : spikes) {
            longest = Math.max(longest, wait.nanos);
        }
        boolean checkedRoom = false;
        boolean full = false;
        for (long start : waiting.values()) {
            long elapsed = now - start;
            if (elapsed >= SPIKE.toNanos()) {
                if (!checkedRoom) {
                    checkedRoom = true;
                    full = !PoolInfo.hasRoom(pool);
                }
                if (full) {
                    longest = Math.max(longest, elapsed);
                }
            }
        }
        return longest == 0L ? Duration.ZERO : Duration.ofNanos(longest);
    }

    synchronized Optional<Recent> recent() {
        long now = nanoTime.getAsLong();
        ended.removeIf(wait -> now - wait.endNanos > MEMORY.toNanos());
        long[] still = waiting.values().stream().mapToLong(start -> now - start)
            .filter(nanos -> nanos >= LONG.toNanos() && !PoolInfo.hasRoom(pool)).toArray();
        long longest = ended.stream().mapToLong(Wait::nanos).max().orElse(0);
        for (long nanos : still) {
            longest = Math.max(longest, nanos);
        }
        return longest == 0 ? Optional.empty()
            : Optional.of(new Recent(ended.size() + still.length, still.length, Duration.ofNanos(longest)));
    }
}
