package io.github.khopland.varde.recurring;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.EncodedPusher;
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * SQL-native recurring scheduler backed by {@code varde.schedule}.
 *
 * <p>Claims due schedules using {@code WHERE NOT paused AND next_fire_at <= ?
 * FOR UPDATE SKIP LOCKED}, enqueues each task via {@link EncodedPusher#coalesce}
 * in the same transaction with per-row savepoint isolation, wakes workers post-commit,
 * and sleeps event-driven until {@code min(next_fire_at)}.
 */
public final class VardeScheduler implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(VardeScheduler.class);

    private static final Duration ERROR_BACKOFF = Duration.ofSeconds(60);
    private static final int FIRE_LIMIT = 50;
    private static final long MIN_SLEEP_MS = 50L;
    private static final long MAX_SLEEP_MS = 30_000L;
    /** Longest wait between looks at due schedules that another node holds. */
    private static final long MAX_CONTENDED_SLEEP_MS = 1_000L;
    private static final Duration SHUTDOWN_JOIN_TIMEOUT = Duration.ofSeconds(5);

    private final Varde varde;
    private final PayloadCodecs codecs;
    private final ScheduleStore store;
    private final SchedulerObserver observer;

    private final ReentrantLock fireLock = new ReentrantLock();
    private final ReentrantLock wakeLock = new ReentrantLock();
    private final Condition wakeCond = wakeLock.newCondition();
    private final AtomicLong wakeEpoch = new AtomicLong();
    /** Null while the scheduler is stopped. */
    private final AtomicReference<@Nullable Thread> loop = new AtomicReference<>();

    public VardeScheduler(
        DataSource dataSource,
        Varde varde,
        PayloadCodecs codecs,
        Supplier<Duration> clockOffsetSupplier
    ) {
        this(dataSource, varde, codecs, clockOffsetSupplier, SchedulerObserver.NOOP);
    }

    public VardeScheduler(
        DataSource dataSource,
        Varde varde,
        PayloadCodecs codecs,
        Supplier<Duration> clockOffsetSupplier,
        SchedulerObserver observer
    ) {
        this.varde = Objects.requireNonNull(varde, "varde");
        // Same schema as the engine: schedules live next to its tables
        DataSource wrappedDataSource = SqlSchema.of(varde.schema())
            .wrap(Objects.requireNonNull(dataSource, "dataSource"));
        this.codecs = PayloadCodecs.chain(List.of(Objects.requireNonNull(codecs, "codecs"), PayloadCodecs.builtIn()));
        this.store = new ScheduleStore(
            wrappedDataSource, Objects.requireNonNull(clockOffsetSupplier, "clockOffsetSupplier"));
        this.observer = SchedulerObserver.composite(List.of(Objects.requireNonNull(observer, "observer")));
    }

    /** Starts to fire schedules, also after a {@link #close()}. */
    public void start() {
        Thread thread = Thread.ofVirtual().name("varde-scheduler").unstarted(this::runLoop);
        if (loop.compareAndSet(null, thread)) {
            thread.start();
        }
    }

    /** True after {@link #start()} and before {@link #close()}. */
    public boolean isRunning() {
        return loop.get() != null;
    }

    /** Registers or updates a recurring schedule in {@code varde.schedule}, preserving headers. */
    public <T> void register(RecurringSchedule<T> schedule) {
        Objects.requireNonNull(schedule, "schedule");
        PayloadCodec<T> codec = resolveCodec(schedule.topicName(), schedule.payloadType());
        byte @Nullable [] payloadBytes = schedule.payload() != null ? codec.encode(schedule.payload()) : null;
        String headersJson = ExtensionJdbc.headersJson(schedule.headers());
        store.register(schedule, codec.contentType(), payloadBytes, headersJson);
        wake();
    }

    /**
     * Deletes any schedules in {@code varde.schedule} whose name is NOT in {@code activeScheduleNames}.
     * Useful when opting into code-as-source-of-truth reconciliation.
     */
    public int pruneExcept(Collection<String> activeScheduleNames) {
        Objects.requireNonNull(activeScheduleNames, "activeScheduleNames");
        return store.pruneExcept(activeScheduleNames);
    }

    /** Returns every schedule in {@code varde.schedule}, ordered by name. */
    public List<ScheduleInfo> list() {
        return store.list();
    }

    /** Returns the schedule named {@code name}, or empty if none exists. */
    public Optional<ScheduleInfo> find(String name) {
        Objects.requireNonNull(name, "name");
        return store.find(name);
    }

    /**
     * Immediately fires {@code name} once, pushing its task without changing its regular
     * {@code next_fire_at} schedule (works even if paused). Returns {@code true} if the schedule
     * existed and fired, or {@code false} if no schedule with that name exists.
     */
    public boolean triggerNow(String name) {
        Objects.requireNonNull(name, "name");
        long started = System.nanoTime();
        AtomicReference<@Nullable String> topicHolder = new AtomicReference<>();
        try {
            boolean fired = store.triggerNow(name, topicHolder::set);
            if (fired) {
                String topicName = topicHolder.get();
                if (topicName != null && varde instanceof VardeEngine engine) {
                    engine.announceReady(topicName);
                }
                observer.onFired(name, topicName != null ? topicName : "", true, System.nanoTime() - started);
            }
            return fired;
        } catch (RuntimeException e) {
            String topicName = topicHolder.get();
            observer.onFireFailed(name, topicName != null ? topicName : "", e, System.nanoTime() - started);
            throw e;
        }
    }

    /**
     * Pauses {@code name}. Returns {@code true} if the schedule existed and was not already paused.
     */
    public boolean pause(String name) {
        Objects.requireNonNull(name, "name");
        return store.pause(name);
    }

    /**
     * Resumes a paused schedule from now on. Times that passed while it was paused are skipped: it fires next at its
     * next regular time, and a fixed rate stays on the grid it had. Returns {@code true} if the schedule was paused
     * and is now resumed, or {@code false} if it did not exist or was not paused.
     */
    public boolean resume(String name) {
        Objects.requireNonNull(name, "name");
        boolean resumed = store.resume(name);
        if (resumed) {
            wake();
        }
        return resumed;
    }

    /** Deletes {@code name}. Returns {@code true} if a schedule with that name existed. */
    public boolean delete(String name) {
        Objects.requireNonNull(name, "name");
        return store.delete(name);
    }

    /**
     * Executes one immediate fire pass synchronously (useful in tests after advancing clock).
     * Each row runs under its own JDBC {@link java.sql.Savepoint} so one invalid or failing schedule
     * backs off and never blocks healthy sibling schedules.
     */
    public int fireDueOnce() {
        return fireDue().fired();
    }

    private ScheduleStore.FirePass fireDue() {
        fireLock.lock();
        try {
            return fireDueLocked();
        } finally {
            fireLock.unlock();
        }
    }

    private ScheduleStore.FirePass fireDueLocked() {
        ScheduleStore.FirePass pass = store.fireDue(FIRE_LIMIT, ERROR_BACKOFF);
        if (!pass.firedTopics().isEmpty() && varde instanceof VardeEngine engine) {
            for (String topic : pass.firedTopics()) {
                engine.announceReady(topic);
            }
        }
        for (ScheduleStore.FiredEvent ev : pass.firedEvents()) {
            observer.onFired(ev.scheduleName(), ev.topicName(), false, ev.durationNanos());
        }
        for (ScheduleStore.FailedEvent ev : pass.failedEvents()) {
            observer.onFireFailed(ev.scheduleName(), ev.topicName(), ev.error(), ev.durationNanos());
        }
        return pass;
    }

    /**
     * Test hook: clears {@code last_fired_at} and recomputes every schedule's {@code next_fire_at}
     * from the current (possibly simulated) DB clock, as if each schedule had just been registered.
     * Used to reset recurring state between tests after the simulated clock has moved.
     */
    public int resetScheduleState() {
        int updated;
        fireLock.lock();
        try {
            updated = store.resetScheduleState();
        } finally {
            fireLock.unlock();
        }
        wake();
        return updated;
    }

    public void wake() {
        wakeEpoch.incrementAndGet();
        wakeLock.lock();
        try {
            wakeCond.signalAll();
        } finally {
            wakeLock.unlock();
        }
    }

    /** Gracefully stops the scheduler loop without interrupting active JDBC socket I/O unless join times out. */
    @Override
    public void close() {
        Thread t = loop.getAndSet(null);
        wake();
        if (t != null) {
            try {
                t.join(SHUTDOWN_JOIN_TIMEOUT);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (t.isAlive()) {
                t.interrupt();
                try {
                    t.join(Duration.ofSeconds(1));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    /** Whether this thread is still the one that fires schedules. */
    private boolean isMine() {
        return loop.get() == Thread.currentThread();
    }

    private void runLoop() {
        int contendedPasses = 0;
        boolean failing = false;
        while (isMine()) {
            // Read the wake epoch BEFORE querying so a register()/resume() racing with this pass cannot be missed.
            long seen = wakeEpoch.get();
            long sleepMs = MAX_SLEEP_MS;
            try {
                ScheduleStore.FirePass pass = fireDue();
                if (pass.due() >= FIRE_LIMIT) {
                    continue;
                }
                Long untilNext = store.millisUntilNextFire();
                if (failing) {
                    failing = false;
                    log.info("The recurring scheduler works again");
                }
                // Due, yet this pass got nothing: another node has the row locked and is firing it
                boolean contended = untilNext != null && untilNext <= 0 && pass.due() == 0;
                contendedPasses = contended ? contendedPasses + 1 : 0;
                if (contended) {
                    sleepMs = contendedSleepMs(contendedPasses, ThreadLocalRandom.current().nextDouble());
                } else if (untilNext != null) {
                    // One more, because the fraction was cut off: waking early would find nothing due
                    sleepMs = Math.clamp(untilNext + 1, MIN_SLEEP_MS, MAX_SLEEP_MS);
                }
            } catch (Throwable e) {
                if (isMine()) {
                    if (failing) {
                        log.debug("Recurring scheduler cycle failed again: {}", e.toString());
                    } else {
                        failing = true;
                        log.warn("Recurring scheduler cycle failed, trying again every second: {}", e.toString());
                    }
                    sleepMs = 1_000L;
                }
            }

            long remaining = TimeUnit.MILLISECONDS.toNanos(sleepMs);
            wakeLock.lock();
            try {
                while (remaining > 0 && wakeEpoch.get() == seen && isMine()) {
                    remaining = wakeCond.awaitNanos(remaining);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                wakeLock.unlock();
            }
        }
    }

    /**
     * How long to wait after the {@code passes}th pass in a row that found due schedules held by another node:
     * doubling from 50 ms to 1 s, with {@code random} (0 to 1) taking off up to half so nodes do not move in step.
     */
    static long contendedSleepMs(int passes, double random) {
        long full = Math.min(MAX_CONTENDED_SLEEP_MS, MIN_SLEEP_MS << Math.clamp(passes - 1, 0, 10));
        return Math.max(MIN_SLEEP_MS, Math.round(full * (1.0 - random / 2)));
    }

    static Instant computeNextFire(
        @Nullable String cronExpr,
        @Nullable Duration interval,
        String zone,
        Instant now,
        @Nullable Instant previousNextFire
    ) {
        return computeNextFire(cronExpr != null ? CronExpression.parse(cronExpr) : null, interval, ZoneId.of(zone),
            now, previousNextFire);
    }

    static Instant computeNextFire(
        @Nullable CronExpression cron,
        @Nullable Duration interval,
        ZoneId zone,
        Instant now,
        @Nullable Instant previousNextFire
    ) {
        if (cron != null) {
            return cron.nextAfter(now, zone);
        }
        if (interval != null) {
            long intervalMs = interval.toMillis();
            if (intervalMs <= 0) {
                throw new IllegalArgumentException("interval must be >= 1 millisecond");
            }
            // Drift-free fixed-rate advancement from previousNextFire when available
            if (previousNextFire != null && !previousNextFire.isAfter(now)) {
                long elapsedMs = Duration.between(previousNextFire, now).toMillis();
                long steps = (elapsedMs / intervalMs) + 1;
                return previousNextFire.plusMillis(Math.multiplyExact(steps, intervalMs));
            }
            return now.plusMillis(intervalMs);
        }
        throw new IllegalStateException("Schedule has neither cron nor interval");
    }

    @SuppressWarnings("unchecked")
    private <T> PayloadCodec<T> resolveCodec(String topic, TypeRef<T> typeRef) {
        PayloadCodec<?> codec = codecs.codecFor(topic, typeRef);
        if (codec == null) {
            throw new VardeException("No PayloadCodec registered for " + typeRef);
        }
        return (PayloadCodec<T>) codec;
    }
}
