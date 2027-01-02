package io.github.khopland.varde.recurring;


import io.github.khopland.varde.TopicRef;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;
import static java.time.temporal.ChronoUnit.MILLIS;

class VardeSchedulerTest {

    static final TopicRef<String> TICKS_TOPIC = TopicRef.of("ticks", String.class);

    private static final class TicksHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return TICKS_TOPIC; }

        private final AtomicInteger ran = new AtomicInteger();
        private final List<Instant> scheduledFor = new CopyOnWriteArrayList<>();
        private boolean fails;

        @Override
        public Decision handle(Task<String> task) {
            scheduledFor.add(Objects.requireNonNullElse(task.scheduledFor(), Instant.MIN));
            if (fails) {
                return Decision.deadLetter(new IllegalStateException("broken"));
            }
            ran.incrementAndGet();
            return Decision.success();
        }
    }

    private final TicksHandler ticks = new TicksHandler();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b.handler(ticks));

    private VardeScheduler scheduler;

    @BeforeEach
    void setUp() {
        scheduler = scheduler(ext.dataSource());
    }

    private VardeScheduler scheduler(DataSource dataSource) {
        return new VardeScheduler(dataSource, ext.varde(), PayloadCodecs.builtIn(), ext::clockOffset);
    }

    @Test
    void resumingAfterDaysWaitsForTheNextRegularTimeAndKeepsTheGrid() throws Exception {
        registerHourly("hourly");
        scheduler.register(RecurringSchedule.cron("half-past", TICKS_TOPIC, "half-past", "x", "30 * * * *", ZoneOffset.UTC));
        Instant firstHourly = nextFireAt("hourly");

        scheduler.pause("hourly");
        scheduler.pause("half-past");
        ext.advanceClock(Duration.ofDays(3).plusMinutes(10));
        scheduler.resume("hourly");
        scheduler.resume("half-past");

        Instant now = Instant.now().plus(ext.clockOffset());
        assertThat(scheduler.fireDueOnce()).isZero();
        assertThat(nextFireAt("hourly")).isEqualTo(firstHourly.plus(Duration.ofDays(3)));
        assertThat(nextFireAt("half-past")).isAfter(now.minusSeconds(60)).isBefore(now.plus(Duration.ofMinutes(61)));
        assertThat(nextFireAt("half-past").atZone(ZoneOffset.UTC).getMinute()).isEqualTo(30);

        ext.advanceClock(Duration.ofHours(1));
        assertThat(scheduler.fireDueOnce()).isEqualTo(2);
    }

    @Test
    void resumingLeavesATimeThatHasNotPassedAndARunningScheduleAlone() throws Exception {
        registerHourly("hourly");
        Instant next = nextFireAt("hourly");
        scheduler.pause("hourly");
        scheduler.resume("hourly");
        assertThat(nextFireAt("hourly")).isEqualTo(next);

        // Overdue but running: resume() must not swallow the firing that is due
        ext.advanceClock(Duration.ofMinutes(61));
        scheduler.resume("hourly");
        scheduler.resume("no-such-schedule");
        assertThat(scheduler.fireDueOnce()).isEqualTo(1);
    }

    /** The dashboard cannot evaluate cron, so it leaves this marker for the scheduler (see UiQueries). */
    @Test
    void aCronScheduleResumedFromTheDashboardGetsItsNextTimeWithoutFiring() throws Exception {
        scheduler.register(RecurringSchedule.cron("yearly", TICKS_TOPIC, "yearly", "x", "0 0 1 1 *", ZoneOffset.UTC));
        Instant next = nextFireAt("yearly");
        execute("UPDATE varde.schedule SET next_fire_at = 'epoch', updated_at = now()");

        assertThat(scheduler.fireDueOnce()).isZero();
        assertThat(nextFireAt("yearly")).isEqualTo(next);

        // A time that came after the resume but before this pass is still owed
        execute("UPDATE varde.schedule SET next_fire_at = 'epoch', updated_at = now() - interval '2 years'");
        assertThat(scheduler.fireDueOnce()).isEqualTo(1);
        assertThat(nextFireAt("yearly")).isEqualTo(next);
    }

    @Test
    void aFailedFiringIsRetriedWithoutMovingTheFixedRateGrid() throws Exception {
        registerHourly("hourly");
        Instant first = nextFireAt("hourly");
        ext.advanceClock(Duration.ofMinutes(61));

        execute("ALTER TABLE varde.run_queue ADD CONSTRAINT break_push CHECK (identifier <> 'hourly') NOT VALID");
        assertThat(scheduler.fireDueOnce()).isZero();
        Instant retryAt = nextFireAt("hourly");
        assertThat(retryAt).isCloseTo(Instant.now().plus(ext.clockOffset()).plusSeconds(60), within(5_000, MILLIS));
        ext.advanceClock(Duration.ofSeconds(61));
        assertThat(scheduler.fireDueOnce()).isZero();
        assertThat(nextFireAt("hourly")).isAfter(retryAt);

        execute("ALTER TABLE varde.run_queue DROP CONSTRAINT break_push");
        ext.advanceClock(Duration.ofSeconds(61));
        assertThat(scheduler.fireDueOnce()).isEqualTo(1);
        assertThat(nextFireAt("hourly")).isEqualTo(first.plus(Duration.ofHours(1)));
    }

    @Test
    void theHandlerIsToldWhichTimeItRunsForAlsoWhenItRunsLate() throws Exception {
        registerHourly("hourly");
        Instant due = nextFireAt("hourly");
        ext.advanceClock(Duration.ofMinutes(200)); // three times were missed: one task makes up for them
        assertThat(scheduler.fireDueOnce()).isEqualTo(1);
        ticks.fails = true;
        ext.tester().drain(TICKS_TOPIC);

        ticks.fails = false;
        assertThat(ext.varde().admin().topic("ticks").tasks(
            ext.varde().admin().topic("ticks").deadLetters(1).getFirst().taskId()).revive()).isEqualTo(1);
        ext.tester().drain(TICKS_TOPIC);
        assertThat(ticks.scheduledFor).containsExactly(due, due);

        Instant next = nextFireAt("hourly");
        ext.advanceClock(Duration.ofHours(1));
        assertThat(scheduler.fireDueOnce()).isEqualTo(1);
        ext.advanceClock(Duration.ofHours(1));
        assertThat(scheduler.fireDueOnce()).isEqualTo(1); // merges into the one that still waits
        ext.tester().drain(TICKS_TOPIC);
        assertThat(ticks.scheduledFor).containsExactly(due, due, next.plus(Duration.ofHours(1)));

        ext.varde().push(TICKS_TOPIC, "by-hand", "x");
        ext.tester().drain(TICKS_TOPIC);
        assertThat(ticks.scheduledFor).last().isEqualTo(Instant.MIN);
    }

    @Test
    void aFiringThatFailedFirstIsStillForTheTimeItWasDue() throws Exception {
        RecurringSchedule<String> yearly =
            RecurringSchedule.cron("yearly", TICKS_TOPIC, "yearly", "x", "0 0 1 1 *", ZoneOffset.UTC);
        scheduler.register(yearly);
        Instant due = Instant.parse("2020-01-01T00:00:00Z");
        // Resumed from the dashboard late in 2019, so the scheduler works the time out itself
        execute("UPDATE varde.schedule SET next_fire_at = 'epoch', updated_at = '2019-12-01T00:00:00Z'");
        execute("ALTER TABLE varde.run_queue ADD CONSTRAINT break_push CHECK (identifier <> 'yearly') NOT VALID");
        assertThat(scheduler.fireDueOnce()).isZero();
        execute("ALTER TABLE varde.run_queue DROP CONSTRAINT break_push");
        scheduler.register(yearly); // a node that starts meanwhile doesn't forget it
        ext.advanceClock(Duration.ofSeconds(61));
        assertThat(scheduler.fireDueOnce()).isEqualTo(1);
        ext.tester().drain(TICKS_TOPIC);
        assertThat(ticks.scheduledFor).containsExactly(due);
    }

    @Test
    void anotherCronExpressionForgetsTheTimeThatTheOldOneMissed() throws Exception {
        scheduler.register(RecurringSchedule.cron("s", TICKS_TOPIC, "s", "x", "0 * * * *", ZoneOffset.UTC));
        execute("UPDATE varde.schedule SET phase_at = next_fire_at - interval '5 hours'"); // as after a failed firing
        scheduler.register(RecurringSchedule.cron("s", TICKS_TOPIC, "s", "x", "30 * * * *", ZoneOffset.UTC));
        Instant due = nextFireAt("s");
        ext.advanceClock(Duration.ofMinutes(61));
        assertThat(scheduler.fireDueOnce()).isEqualTo(1);
        ext.tester().drain(TICKS_TOPIC);
        assertThat(ticks.scheduledFor).containsExactly(due);
    }

    @Test
    void contendedWaitsDoubleUpToASecondWithJitter() {
        assertThat(List.of(1, 2, 3, 4, 5, 6, 50).stream().map(n -> VardeScheduler.contendedSleepMs(n, 0.0)))
            .containsExactly(50L, 100L, 200L, 400L, 800L, 1_000L, 1_000L);
        assertThat(VardeScheduler.contendedSleepMs(4, 1.0)).isEqualTo(200L);
        assertThat(VardeScheduler.contendedSleepMs(1, 1.0)).isEqualTo(50L);
    }

    @Test
    void aNodeBacksOffWhileAnotherHoldsTheDueRowAndUsesTwoConnectionsPerPass() throws Exception {
        registerHourly("hourly");
        ext.advanceClock(Duration.ofMinutes(61));
        List<Long> connections = new CopyOnWriteArrayList<>();
        DataSource counting = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
            new Class<?>[] {DataSource.class}, (_, method, args) -> {
                connections.add(System.nanoTime());
                return method.invoke(ext.dataSource(), args);
            });

        try (Connection holder = ext.dataSource().getConnection(); Statement st = holder.createStatement();
             VardeScheduler waiting = scheduler(counting)) {
            holder.setAutoCommit(false);
            st.execute("SELECT 1 FROM varde.schedule FOR UPDATE");
            waiting.start();
            // Passes 1 to 6 start with connections 0, 2, 4, 6, 8 and 10
            await(() -> connections.size() > 10);
            Duration fivePauses = Duration.ofNanos(connections.get(10) - connections.get(0));
            // 50 + 100 + 200 + 400 + 800 ms, less at most half of each; the old loop took 5 x 50 ms
            assertThat(fivePauses).isGreaterThan(Duration.ofMillis(750));

            holder.rollback();
            holder.setAutoCommit(true);
            await(() -> nextFireAt("hourly").isAfter(Instant.now().plus(ext.clockOffset())));
        }
    }

    @Test
    void goesOnWhenTheDatabaseIsBack() throws Exception {
        registerHourly("hourly");
        ext.advanceClock(Duration.ofMinutes(61));
        AtomicInteger refused = new AtomicInteger();
        AtomicBoolean down = new AtomicBoolean(true);
        DataSource failing = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
            new Class<?>[] {DataSource.class}, (_, method, args) -> {
                if (down.get()) {
                    refused.incrementAndGet();
                    throw new SQLException("Connection refused", "08001");
                }
                return method.invoke(ext.dataSource(), args);
            });
        try (VardeScheduler stubborn = scheduler(failing)) {
            assertThatThrownBy(stubborn::list).isInstanceOf(VardeException.class).hasMessage("Failed to list schedules");
            assertThatThrownBy(() -> stubborn.find("hourly")).isInstanceOf(VardeException.class)
                .hasMessage("Failed to find schedule hourly");
            refused.set(0);
            stubborn.start();
            await(() -> refused.get() > 1);
            down.set(false);
            await(() -> nextFireAt("hourly").isAfter(Instant.now().plus(ext.clockOffset())));
        }
    }

    @Test
    void aScheduleFiresOnceEachTimeItIsDueOnOneOfTheNodes() throws Exception {
        registerHourly("hourly");
        List<VardeScheduler> nodes = List.of(scheduler, scheduler(ext.dataSource()), scheduler(ext.dataSource()));
        try (ExecutorService threads = Executors.newFixedThreadPool(nodes.size())) {
            for (int hour = 1; hour <= 12; hour++) {
                ext.advanceClock(Duration.ofHours(1));
                CyclicBarrier together = new CyclicBarrier(nodes.size());
                List<Future<Integer>> passes = nodes.stream().map(node -> threads.submit(() -> {
                    together.await();
                    return node.fireDueOnce() + node.fireDueOnce();
                })).toList();
                int fired = 0;
                for (Future<Integer> pass : passes) {
                    fired += pass.get();
                }
                assertThat(fired).as("hour %d", hour).isEqualTo(1);
                ext.tester().drain("ticks");
                assertThat(ticks.ran).as("hour %d", hour).hasValue(hour);
            }
        }
    }

    /** Another node fires the schedule before the first, the second, ... statement of a node that registers it. */
    @ParameterizedTest
    @ValueSource(strings = {"0 * * * *", "0,30 * * * *"})
    void registeringWhileAnotherNodeFiresDoesNotFireTheSameTimeTwice(String registered) throws Exception {
        int statements = Integer.MAX_VALUE;
        for (int before = 0; before < statements; before++) {
            String name = "s" + before;
            scheduler.register(RecurringSchedule.cron(name, TICKS_TOPIC, name, "x", "0 * * * *", ZoneOffset.UTC));
            Instant due = nextFireAt(name);
            int fireBefore = before;
            AtomicInteger prepared = new AtomicInteger();
            AtomicInteger fired = new AtomicInteger();
            DataSource interrupted = beforeEachStatement(() -> {
                if (prepared.getAndIncrement() == fireBefore) {
                    ext.advanceClock(Duration.between(Instant.now().plus(ext.clockOffset()), due).plusSeconds(1));
                    fired.addAndGet(scheduler.fireDueOnce());
                }
            });

            scheduler(interrupted).register(
                RecurringSchedule.cron(name, TICKS_TOPIC, name, "x", registered, ZoneOffset.UTC));
            fired.addAndGet(scheduler.fireDueOnce());

            if (registered.equals("0 * * * *")) {
                assertThat(fired).as("fired before statement %d", before).hasValue(1);
            } else {
                // A time that was due but had not fired is dropped with the old expression
                assertThat(fired.get()).as("fired before statement %d", before).isLessThanOrEqualTo(1);
            }
            assertThat(nextFireAt(name)).isAfter(due);
            scheduler.delete(name);
            statements = prepared.get();
        }
        assertThat(statements).isGreaterThan(1);
    }

    /** The other node adds the schedule too. */
    @Test
    void registeringANewScheduleWhileAnotherNodeAddsAndFiresItDoesNotFireTheSameTimeTwice() throws Exception {
        for (int before = 0;; before++) {
            RecurringSchedule<String> hourly =
                RecurringSchedule.cron("new" + before, TICKS_TOPIC, "new" + before, "x", "0 * * * *", ZoneOffset.UTC);
            int addBefore = before;
            AtomicInteger prepared = new AtomicInteger();
            AtomicInteger fired = new AtomicInteger();
            DataSource interrupted = beforeEachStatement(() -> {
                if (prepared.getAndIncrement() == addBefore) {
                    scheduler.register(hourly);
                    Instant due = scheduler.find(hourly.name()).orElseThrow().nextFireAt();
                    ext.advanceClock(Duration.between(Instant.now().plus(ext.clockOffset()), due).plusSeconds(1));
                    fired.addAndGet(scheduler.fireDueOnce());
                }
            });

            scheduler(interrupted).register(hourly);
            fired.addAndGet(scheduler.fireDueOnce());
            if (prepared.get() <= before) { // not interrupted any more
                assertThat(before).isGreaterThan(1);
                return;
            }

            assertThat(fired).as("added and fired before statement %d", before).hasValue(1);
            scheduler.delete(hourly.name());
        }
    }

    private DataSource beforeEachStatement(Runnable action) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
            new Class<?>[] {DataSource.class}, (_, method, args) -> {
                Object result = method.invoke(ext.dataSource(), args);
                return !(result instanceof Connection conn) ? result
                    : Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[] {Connection.class},
                        (_, connMethod, connArgs) -> {
                            if (connMethod.getName().equals("prepareStatement")) {
                                action.run();
                            }
                            return connMethod.invoke(conn, connArgs);
                        });
            });
    }

    private void registerHourly(String name) {
        scheduler.register(RecurringSchedule.fixedRate(name, TICKS_TOPIC, name, "x", Duration.ofHours(1)));
    }

    private interface Condition {
        boolean holds() throws Exception;
    }

    private static void await(Condition condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.holds()) {
            assertThat(System.nanoTime()).isLessThan(deadline);
            Thread.sleep(10);
        }
    }

    private void execute(String sql) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private Instant nextFireAt(String name) throws SQLException {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT next_fire_at FROM varde.schedule WHERE name = ?")) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                Timestamp ts = rs.getTimestamp(1);
                return ts.toInstant();
            }
        }
    }

    @Test
    @SuppressWarnings("NullAway")
    void namedOperationsRejectANullName() {
        assertThatThrownBy(() -> scheduler.pause(null)).isInstanceOf(NullPointerException.class).hasMessage("name");
        assertThatThrownBy(() -> scheduler.resume(null)).isInstanceOf(NullPointerException.class).hasMessage("name");
        assertThatThrownBy(() -> scheduler.delete(null)).isInstanceOf(NullPointerException.class).hasMessage("name");
    }
}
