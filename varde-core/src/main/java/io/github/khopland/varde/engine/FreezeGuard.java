package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;

/**
 * Lets virtual threads run again when HikariCP keeps all of them from it. A thread that gives a connection back while another
 * waits for one stays in HikariCP until that one has run. An interrupted virtual thread doesn't let go of its CPU meanwhile. With
 * as many of those as there are CPUs, no virtual thread ever runs again, and since heartbeats go on, no other node takes over.
 * It ends when a thread of the operating system takes the connections that lie in the pool.
 */
final class FreezeGuard {

    static final Duration INTERVAL = Duration.ofMillis(500);
    private static final long LET_RUN_MS = 50;

    private final DataSource pool;
    private final Executor virtualThreads;
    private final AtomicBoolean freeing = new AtomicBoolean();
    /** Counted down by a virtual thread, if any of them gets to run. */
    private volatile CountDownLatch pulse = new CountDownLatch(0);

    /** @param pool the HikariCP pool, see {@link PoolInfo#hikariPool} */
    FreezeGuard(DataSource pool) {
        this(pool, task -> Thread.ofVirtual().name("varde-pulse").start(task));
    }

    FreezeGuard(DataSource pool, Executor virtualThreads) {
        this.pool = pool;
        this.virtualThreads = virtualThreads;
    }

    /** For a timer with threads of the operating system, every {@link #INTERVAL}. */
    void look() {
        CountDownLatch last = pulse;
        if (last.getCount() == 0) {
            CountDownLatch next = new CountDownLatch(1);
            pulse = next;
            virtualThreads.execute(next::countDown);
        } else if (isLeftLying() && freeing.compareAndSet(false, true)) {
            Thread.ofPlatform().daemon(true).name("varde-unfreeze").start(() -> free(last)); // the pool may make it wait
        }
    }

    /**
     * Whether the pool has a connection to spare while somebody waits for one. That is also so while handlers use up the CPUs and
     * keep a thread that was given a connection from running. Taking it then makes others wait half a second longer at most, and
     * only in a pool of one or two connections.
     */
    private boolean isLeftLying() {
        return PoolInfo.use(pool).map(use -> use.waiting() > 0 && use.open() > use.active()).orElse(false);
    }

    /** @param stuck the pulse that has not run yet */
    private void free(CountDownLatch stuck) {
        List<Connection> taken = new ArrayList<>();
        try {
            taken.add(pool.getConnection());
            // Those that wait can run before the pulse does, and with all connections taken it can still last a moment
            for (long quiet = 0; !stuck.await(LET_RUN_MS, TimeUnit.MILLISECONDS) && quiet < INTERVAL.toMillis(); quiet += LET_RUN_MS) {
                if (isLeftLying()) {
                    taken.add(pool.getConnection());
                    quiet = 0;
                }
            }
            if (stuck.getCount() == 0) {
                VardeEngine.log.warn("No virtual thread could run for {} ms or more, so tasks stood still. They run again. HikariCP causes "
                    + "it when threads are interrupted, as by a timeout, while they give a connection back. Handlers that compute for "
                    + "long without a pause can cause it too", INTERVAL.toMillis());
            }
        } catch (SQLException | RuntimeException e) {
            VardeEngine.log.debug("Could not take a connection to let virtual threads run: {}", e.toString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            freeing.set(false); // first, since close() waits as well if a thread has got stuck again, and then takes another round
            for (Connection connection : taken) {
                try {
                    connection.close();
                } catch (SQLException ignored) {
                    // the pool discards the broken connection
                }
            }
        }
    }
}
