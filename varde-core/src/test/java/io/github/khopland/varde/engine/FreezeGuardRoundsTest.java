package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** When it steps in, with virtual threads that run when the test says so. {@link FreezeGuardTest} has the real thing. */
class FreezeGuardRoundsTest {

    private static final String WARNING = "No virtual thread could run";

    private final List<Runnable> pulses = new CopyOnWriteArrayList<>();
    private final Pool pool = new Pool();
    private final FreezeGuard guard = new FreezeGuard(pool, pulses::add);

    private void letVirtualThreadsRun() {
        pulses.forEach(Runnable::run);
        pulses.clear();
    }

    /** Its thread stays until virtual threads run, or half a second. */
    private static boolean isSteppingIn() {
        return Thread.getAllStackTraces().keySet().stream().anyMatch(thread -> thread.getName().equals("varde-unfreeze"));
    }

    @Test
    void leavesThePoolAloneWhileVirtualThreadsRun() throws Exception {
        pool.use(3, 1, 1);
        for (int i = 0; i < 3; i++) {
            guard.look();
            letVirtualThreadsRun();
        }
        guard.look();
        assertThat(pulses).as("it only looks whether they run").hasSize(1);
        assertThat(pool.taken).hasValue(0);
    }

    @Test
    void takesOnlyWhatLiesInThePoolWhileSomebodyWaits() throws Exception {
        TestDb.await(() -> !isSteppingIn()); // the one of the test before
        guard.look();
        pool.use(3, 1, 0);
        guard.look();
        assertThat(isSteppingIn()).as("nobody waits").isFalse();
        pool.use(3, 3, 1);
        guard.look();
        assertThat(isSteppingIn()).as("nothing lies there").isFalse();
        pool.use(3, 2, 1);
        guard.look();
        TestDb.await(() -> pool.taken.get() == 1);
        letVirtualThreadsRun();
        TestDb.await(() -> pool.returned.get() == 1);
        assertThat(pool.mistakes).isEmpty();
    }

    /** All connections are taken by then, and the thread that holds the CPU may still go on for a moment. */
    @Test
    void saysSoAlsoWhenItTakesAMomentUntilTheyRun() throws Exception {
        pool.use(3, 1, 1);
        try (CapturedLog log = new CapturedLog()) {
            guard.look();
            guard.look();
            TestDb.await(() -> pool.taken.get() == 2);
            int looks = pool.looks.get();
            TestDb.await(() -> pool.looks.get() >= looks + 3);
            assertThat(log.lines(WARNING)).isEmpty();
            assertThat(pool.returned).as("until they run").hasValue(0);
            letVirtualThreadsRun();
            TestDb.await(() -> pool.returned.get() == 2);
            assertThat(log.lines(WARNING)).hasSize(1);
        }
    }

    @Test
    void givesUpSoonAndTriesAgain() throws Exception {
        pool.use(2, 1, 1);
        try (CapturedLog log = new CapturedLog()) {
            guard.look();
            guard.look();
            TestDb.await(() -> pool.returned.get() == 1);
            assertThat(log.lines(WARNING)).as("they still don't run").isEmpty();

            pool.refuses = true;
            guard.look();
            TestDb.await(() -> pool.refused.get() == 1);
            pool.refuses = false;
            TestDb.await(() -> { // until the round before has ended
                guard.look();
                return pool.taken.get() == 2;
            });
            letVirtualThreadsRun();
            TestDb.await(() -> pool.returned.get() == 2);
            assertThat(log.lines(WARNING)).hasSize(1);
        }
    }

    /** Has as many connections in use as the test says, and those that the guard takes. */
    static final class Pool extends HikariDataSource {
        final AtomicInteger taken = new AtomicInteger();
        final AtomicInteger returned = new AtomicInteger();
        final AtomicInteger refused = new AtomicInteger();
        final AtomicInteger looks = new AtomicInteger();
        final List<String> mistakes = new CopyOnWriteArrayList<>();
        volatile boolean refuses;
        private int open;
        private int active;
        private int waiting;

        synchronized void use(int open, int active, int waiting) {
            this.open = open;
            this.active = active;
            this.waiting = waiting;
        }

        @Override
        public synchronized Connection getConnection() throws SQLException {
            if (refuses) {
                refused.incrementAndGet();
                throw new SQLException("no connection");
            }
            if (waiting == 0 || active >= open) {
                mistakes.add("took one with " + open + " open, " + active + " in use and " + waiting + " waiting");
            }
            active++;
            taken.incrementAndGet();
            return (Connection) Proxy.newProxyInstance(Pool.class.getClassLoader(), new Class<?>[] { Connection.class }, (_, method, _) -> {
                assertThat(method.getName()).isEqualTo("close");
                giveBack();
                return null;
            });
        }

        private synchronized void giveBack() {
            active--;
            returned.incrementAndGet();
        }

        @Override
        public synchronized HikariPoolMXBean getHikariPoolMXBean() {
            looks.incrementAndGet();
            return new Now(open, active, waiting);
        }
    }

    record Now(int open, int active, int waiting) implements HikariPoolMXBean {
        @Override
        public int getIdleConnections() {
            return open - active;
        }

        @Override
        public int getActiveConnections() {
            return active;
        }

        @Override
        public int getTotalConnections() {
            return open;
        }

        @Override
        public int getThreadsAwaitingConnection() {
            return waiting;
        }

        @Override
        public void softEvictConnections() {
            throw new AssertionError("not asked for");
        }

        @Override
        public void suspendPool() {
            throw new AssertionError("not asked for");
        }

        @Override
        public void resumePool() {
            throw new AssertionError("not asked for");
        }
    }
}
