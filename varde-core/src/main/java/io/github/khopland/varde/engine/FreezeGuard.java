package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;

/**
 * Lets virtual threads run again when HikariCP keeps all of them from it. A thread that gives a connection back while another
 * waits for one stays in HikariCP until that one has run. An interrupted virtual thread doesn't let go of its CPU meanwhile. With
 * as many of those as there are CPUs, no virtual thread ever runs again, and since heartbeats go on, no other node takes over.
 * It ends as soon as a thread of the operating system takes the connection.
 */
final class FreezeGuard {

    static final Duration INTERVAL = Duration.ofMillis(500);
    private static final long LET_RUN_MS = 50;

    private final DataSource pool;
    private final AtomicBoolean freeing = new AtomicBoolean();
    /** Counted down by a virtual thread, if any of them gets to run. */
    private volatile CountDownLatch pulse = new CountDownLatch(0);

    FreezeGuard(DataSource pool) {
        this.pool = pool;
    }

    /** For a timer with threads of the operating system, every {@link #INTERVAL}. */
    void look() {
        if (pulse.getCount() == 0) {
            CountDownLatch next = new CountDownLatch(1);
            pulse = next;
            Thread.ofVirtual().name("varde-pulse").start(next::countDown);
        } else if (isLeftLying() && freeing.compareAndSet(false, true)) {
            Thread.ofPlatform().daemon(true).name("varde-unfreeze").start(this::free); // the pool may make it wait
        }
    }

    /** Whether the pool has a connection to spare while somebody waits for one. Handlers that use up the CPUs don't cause that. */
    private boolean isLeftLying() {
        return PoolInfo.use(pool).map(use -> use.waiting() > 0 && use.open() > use.active()).orElse(false);
    }

    private void free() {
        List<Connection> taken = new ArrayList<>();
        try {
            do {
                taken.add(pool.getConnection());
            } while (!pulse.await(LET_RUN_MS, TimeUnit.MILLISECONDS) && isLeftLying());
            if (pulse.getCount() == 0) {
                VardeEngine.log.warn("No virtual thread could run for {} ms or more, so tasks stood still. Varde has ended that. HikariCP "
                    + "causes it when threads are interrupted, as by a timeout, while they give a connection back", INTERVAL.toMillis());
            }
        } catch (SQLException | RuntimeException e) {
            VardeEngine.log.debug("Could not take a connection to let virtual threads run: {}", e.toString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            for (Connection connection : taken) {
                try {
                    connection.close();
                } catch (SQLException ignored) {
                    // the pool discards the broken connection
                }
            }
            freeing.set(false);
        }
    }
}
