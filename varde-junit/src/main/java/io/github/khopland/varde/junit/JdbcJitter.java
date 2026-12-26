package io.github.khopland.varde.junit;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import javax.sql.DataSource;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * Optional seeded latency/jitter wrapper for test {@link DataSource}s, activated by
 * {@code -Dvarde.test.jdbcJitterMs=<N>} (with optional {@code -Dvarde.test.jdbcJitterSeed=<long>}).
 *
 * <p>Injecting small random delays before JDBC statement executions and commits surfaces timing races between
 * background engine loops (heartbeats, committers, LISTEN/NOTIFY, housekeeping) that CPU starvation alone misses.
 */
final class JdbcJitter {

    static final String JITTER_MS_PROPERTY = "varde.test.jdbcJitterMs";
    static final String JITTER_SEED_PROPERTY = "varde.test.jdbcJitterSeed";

    private JdbcJitter() {}

    static long configuredMaxJitterMs() {
        return Math.max(0L, Long.getLong(JITTER_MS_PROPERTY, 0L));
    }

    static long configuredSeed() {
        return Long.getLong(JITTER_SEED_PROPERTY, 0x56A2DE_42L);
    }

    /** Creates a {@link PGSimpleDataSource} wrapped with seeded jitter. */
    static DataSource pgDataSource(String host, int port, String db, long maxJitterMs, long seed) {
        PGSimpleDataSource pg = new PGSimpleDataSource();
        pg.setServerNames(new String[] {host});
        pg.setPortNumbers(new int[] {port});
        pg.setDatabaseName(db);
        pg.setUser("postgres");
        pg.setPassword("");
        return wrap(pg, maxJitterMs, seed);
    }

    /** Wraps {@code target} to park for {@code [0, maxJitterMs]} ms on JDBC statement execution and commit. */
    static DataSource wrap(DataSource target, long maxJitterMs, long seed) {
        if (maxJitterMs <= 0) {
            return target;
        }
        long maxNanos = TimeUnit.MILLISECONDS.toNanos(maxJitterMs);
        AtomicLong state = new AtomicLong(seed != 0 ? seed : 0x9E3779B97F4A7C15L);
        JdbcObserver.Listener listener = _ -> park(state.updateAndGet(JdbcJitter::mix), maxNanos);
        return JdbcObserver.wrap(target, listener);
    }

    /** The next of a series of numbers that look random. */
    static long mix(long x) {
        long z = x + 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    static void park(long random, long maxNanos) {
        long delay = Long.remainderUnsigned(random, maxNanos + 1);
        if (delay > 0 && !Thread.currentThread().isInterrupted()) {
            LockSupport.parkNanos(delay);
        }
    }
}
