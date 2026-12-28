package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.engine.Committer.Turn;
import io.github.khopland.varde.engine.TaskStore.Claim;
import io.github.khopland.varde.engine.TaskStore.Committed;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * Seeded deterministic simulation tests for the pure-Java coordination layer ({@link RoundTripGate},
 * {@link DatabaseClock}, {@link IdlePoll}, {@link NodeLease}).
 *
 * <p>Runs without Postgres or wall-clock sleeps. Pass {@code -Dvarde.sim.seed=<long>} to replay a specific seed.
 */
class CoordinationSimulationTest {

    private static final long BASE_SEED = Long.getLong("varde.sim.seed", 0x56A2DE_01L);

    /** Deterministic monotonic and wall clock driven explicitly by tests. */
    static final class SimClock implements NanoClock {
        private long nanos;
        private Instant wall;

        SimClock(long startNanos, Instant startWall) {
            this.nanos = startNanos;
            this.wall = startWall;
        }

        void advance(Duration delta) {
            nanos += delta.toNanos();
            wall = wall.plus(delta);
        }

        void advanceNanos(long deltaNanos) {
            nanos += deltaNanos;
            wall = wall.plusNanos(deltaNanos);
        }

        @Override
        public long nanoTime() {
            return nanos;
        }

        @Override
        public Instant now() {
            return wall;
        }
    }

    @Test
    void databaseClockRespectsBoundsUnderDelayedAndSkewedReplies() {
        for (int trial = 0; trial < 50; trial++) {
            long seed = BASE_SEED + trial;
            Random rng = new Random(seed);
            // Include negative starting nanoTime values to cover signed wrap-around arithmetic.
            long startNanos = rng.nextBoolean() ? Long.MIN_VALUE + 1_000_000_000L : rng.nextLong(1_000_000_000_000L);
            Instant dbWall = Instant.parse("2026-01-01T00:00:00Z");
            SimClock clock = new SimClock(startNanos, dbWall.plusSeconds(rng.nextInt(-300, 301)));
            DatabaseClock dbClock = new DatabaseClock(clock);

            for (int step = 0; step < 200; step++) {
                long askedNanos = clock.nanoTime();
                // Simulate DB clock at request time (with occasional NTP step)
                long rttNanos = rng.nextLong(0, TimeUnit.SECONDS.toNanos(5));
                long dbOffsetAtReplyNanos = rng.nextLong(0, rttNanos + 1);
                Instant reportedDbTime = dbWall.plusNanos(dbOffsetAtReplyNanos);

                clock.advanceNanos(rttNanos);
                dbWall = dbWall.plusNanos(rttNanos);

                dbClock.told(reportedDbTime, askedNanos);

                Instant observed = dbClock.now();
                Instant earliestAllowed = reportedDbTime;
                Instant latestAllowed = reportedDbTime.plusNanos(rttNanos);
                assertThat(observed)
                    .as("seed=%d step=%d observed=%s bounds=[%s, %s]", seed, step, observed, earliestAllowed, latestAllowed)
                    .isBetween(earliestAllowed, latestAllowed);

                // Advance without hearing from DB: DatabaseClock must advance by the exact nanoTime delta.
                long idleNanos = rng.nextLong(1, TimeUnit.SECONDS.toNanos(10));
                clock.advanceNanos(idleNanos);
                dbWall = dbWall.plusNanos(idleNanos);
                assertThat(dbClock.now())
                    .as("seed=%d step=%d monotonic drift", seed, step)
                    .isEqualTo(observed.plusNanos(idleNanos));
            }
        }
    }

    @Test
    void idlePollFailureBackoffIsNeverPreemptedByDrySlots() throws Exception {
        for (int trial = 0; trial < 50; trial++) {
            long seed = BASE_SEED + 1_000 + trial;
            Random rng = new Random(seed);
            SimClock clock = new SimClock(rng.nextLong(), Instant.parse("2026-01-01T00:00:00Z"));
            IdlePoll poll = new IdlePoll(null, clock);

            long failAt = clock.nanoTime();
            poll.backOffAfterFailure();
            long expectedMinimum = failAt + TimeUnit.SECONDS.toNanos(1);

            for (int i = 0; i < 100; i++) {
                clock.advanceNanos(rng.nextLong(0, TimeUnit.MILLISECONDS.toNanos(10)));
                long drySlotDue = clock.nanoTime() + rng.nextLong(0, TimeUnit.MILLISECONDS.toNanos(500));
                poll.dueAt(drySlotDue);
                assertThat(poll.wakeAtNanos() - expectedMinimum)
                    .as("seed=%d i=%d dry slot must not preempt 1s failure backoff", seed, i)
                    .isGreaterThanOrEqualTo(0L);
            }
            assertThat(Thread.ofVirtual().start(() -> poll.dueAt(failAt)).join(Duration.ofSeconds(10)))
                .as("seed=%d slots on other threads don't have to wait for the poll", seed).isTrue();
        }
    }

    @Test
    void nodeLeaseMaxSilentNanosAlwaysLeavesSafetyMargin() {
        Random rng = new Random(BASE_SEED + 2_000);
        for (int i = 0; i < 500; i++) {
            long heartbeatMs = rng.nextLong(50, 10_000);
            long leaseMs = heartbeatMs + rng.nextLong(heartbeatMs, 120_000);
            Duration hb = Duration.ofMillis(heartbeatMs);
            Duration lease = Duration.ofMillis(leaseMs);

            long maxSilent = NodeLease.maxSilentNanos(hb, lease);
            assertThat(maxSilent)
                .as("hb=%s lease=%s", hb, lease)
                .isPositive()
                .isLessThan(lease.toNanos());
        }
    }

    @Test
    void roundTripGatePreservesBoundsSlicesAndClearsOnFailures() throws Exception {
        final int maxRoundTrips = 4;
        for (int trial = 0; trial < 20; trial++) {
            long seed = BASE_SEED + 3_000 + trial;
            Random rng = new Random(seed);
            RoundTripGate<String> gate = new RoundTripGate<>(maxRoundTrips);
            AtomicInteger activeRoundTrips = new AtomicInteger();
            AtomicInteger maxObserved = new AtomicInteger();
            AtomicLong nextTaskId = new AtomicLong(1);
            List<Throwable> unexpected = new CopyOnWriteArrayList<>();

            int workers = 4 + rng.nextInt(9);
            int turnsPerWorker = 8 + rng.nextInt(8);
            CountDownLatch start = new CountDownLatch(1);
            try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<Set<Long>>> futures = new ArrayList<>();
                for (int w = 0; w < workers; w++) {
                    final long workerSeed = seed * 31L + w;
                    futures.add(pool.submit(() -> {
                        Random wrng = new Random(workerSeed);
                        Set<Long> claimedIds = new HashSet<>();
                        start.await();
                        for (int t = 0; t < turnsPerWorker; t++) {
                            int limit = 1 + wrng.nextInt(4);
                            try {
                                Turn turn = gate.turn(List.of(), limit, (_, totalLimit) -> {
                                    if (!gate.isBusy()) {
                                        unexpected.add(new AssertionError("not busy during a round trip"));
                                    }
                                    int active = activeRoundTrips.incrementAndGet();
                                    maxObserved.accumulateAndGet(active, Math::max);
                                    try {
                                        // Deterministic fault injection keyed by totalLimit + nextTaskId
                                        if (Math.floorMod(seed + nextTaskId.get() + totalLimit, 7) == 0) {
                                            throw new IllegalStateException("simulated db error");
                                        }
                                        int available = Math.floorMod(seed + totalLimit, totalLimit + 1);
                                        List<ClaimedRow> rows = new ArrayList<>(available);
                                        for (int i = 0; i < available; i++) {
                                            long id = nextTaskId.getAndIncrement();
                                            rows.add(new ClaimedRow(
                                                id, 1L, Instant.EPOCH, "k-" + id, 1, 0, (short) 0,
                                                "text/plain", null, Map.of(), Map.of(), null, null, null, false));
                                        }
                                        return new Turn(rows, available < totalLimit, false);
                                    } finally {
                                        activeRoundTrips.decrementAndGet();
                                    }
                                });
                                assertThat(turn.claimed().size()).isLessThanOrEqualTo(limit);
                                for (ClaimedRow row : turn.claimed()) {
                                    assertThat(claimedIds.add(row.taskId()))
                                        .as("seed=%d duplicate task id %d", seed, row.taskId())
                                        .isTrue();
                                }
                            } catch (IllegalStateException expected) {
                                if (!"simulated db error".equals(expected.getMessage())) {
                                    unexpected.add(expected);
                                }
                            }
                        }
                        return claimedIds;
                    }));
                }
                start.countDown();
                Set<Long> allClaimed = new HashSet<>();
                for (Future<Set<Long>> f : futures) {
                    for (long id : f.get(15, TimeUnit.SECONDS)) {
                        assertThat(allClaimed.add(id))
                            .as("seed=%d task %d handed to two different slots", seed, id)
                            .isTrue();
                    }
                }
            }

            assertThat(unexpected).isEmpty();
            assertThat(maxObserved.get())
                .as("seed=%d active round trips exceeded bound", seed)
                .isLessThanOrEqualTo(maxRoundTrips);
            assertThat(gate.isBusy()).as("seed=%d gate leaked busy state", seed).isFalse();
        }
    }

    @Test
    void fifoCursorPeriodicallyStartsOverAndRespectsCommitLag() {
        for (int trial = 0; trial < 30; trial++) {
            long seed = BASE_SEED + 4_000 + trial;
            Random rng = new Random(seed);
            SimClock clock = new SimClock(rng.nextLong(), Instant.parse("2026-01-01T00:00:00Z"));
            FifoCursor cursor = new FifoCursor(clock::nanoTime);

            long nextId = 1;
            int startOvers = 0;
            for (int step = 0; step < 150; step++) {
                long from = cursor.next();
                if (from == Long.MIN_VALUE) {
                    startOvers++;
                }
                int limit = 1 + rng.nextInt(4);
                int count = rng.nextInt(limit + 1);
                List<ClaimedRow> rows = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    long id = nextId + i;
                    // Mix brand-new tasks (within 1s commit lag) and older tasks
                    Instant created = rng.nextBoolean()
                        ? clock.now().minusMillis(rng.nextInt(500))
                        : clock.now().minusSeconds(2 + rng.nextInt(10));
                    rows.add(new ClaimedRow(
                        id, 1L, created, "k-" + id, 1, 0, (short) 0,
                        "text/plain", null, Map.of(), Map.of(), null, null, null, false));
                }
                nextId += count;
                clock.advanceNanos(rng.nextLong(TimeUnit.MILLISECONDS.toNanos(1), TimeUnit.MILLISECONDS.toNanos(250)));
                boolean passed = cursor.claimed(from, rows, limit, clock.now());
                assertThat(passed).isEqualTo(from != Long.MIN_VALUE);
            }
            assertThat(startOvers)
                .as("seed=%d FifoCursor must periodically start over so late commits are never stranded", seed)
                .isGreaterThan(1);
        }
    }

    @Test
    void keyedCursorTransitionsIntoAndOutOfSlowModeDeterministically() {
        for (int trial = 0; trial < 30; trial++) {
            long seed = BASE_SEED + 5_000 + trial;
            Random rng = new Random(seed);
            SimClock clock = new SimClock(rng.nextLong(), Instant.parse("2026-01-01T00:00:00Z"));
            KeyedCursor cursor = new KeyedCursor(clock::nanoTime);

            // 1. Three consecutive slow claims enter slow mode and trigger a look-at-all claim
            long id = 100;
            for (int i = 0; i < 3; i++) {
                clock.advance(Duration.ofSeconds(1));
                Claim claim = cursor.next(new Claim(1, 1, false, 1L, 4, ""));
                assertThat(claim.after()).isEqualTo(KeyedCursor.ALL);
                List<ClaimedRow> rows = List.of(new ClaimedRow(
                    id++, 1L, clock.now(), "k" + i, 1, 0, (short) 0,
                    "text/plain", null, Map.of(), Map.of(), null, null, null, false));
                cursor.claimed(claim, new Committed(Map.of(), rows, "k" + i, false, TimeUnit.MILLISECONDS.toNanos(30), null));
            }

            // 2. Under random slow claims + polls, cursor periodically looks at ALL (never permanently skips old keys)
            int lookAtAllCount = 0;
            for (int step = 0; step < 60; step++) {
                clock.advance(Duration.ofMillis(50 + rng.nextInt(400)));
                if (rng.nextInt(5) == 0) {
                    long pollFrom = cursor.startPoll();
                    clock.advance(Duration.ofMillis(1 + rng.nextInt(5)));
                    cursor.polled(pollFrom, rng.nextBoolean());
                }
                Claim claim = cursor.next(new Claim(1, 1, false, 1L, 4, ""));
                if (claim.oldestAfter() != null) {
                    lookAtAllCount++;
                }
                List<ClaimedRow> rows = List.of(new ClaimedRow(
                    id++, 1L, clock.now(), "k" + step, 1, 0, (short) 0,
                    "text/plain", null, Map.of(), Map.of(), null, null, null, false));
                Long oldest = claim.oldestAfter() != null ? 50L : null;
                cursor.claimed(claim, new Committed(
                    Map.of(), rows, "k" + step, false, TimeUnit.MILLISECONDS.toNanos(25), oldest));
            }
            assertThat(lookAtAllCount)
                .as("seed=%d slow KeyedCursor must periodically scan ALL", seed)
                .isPositive();

            // 3. A fast wrapped look-at-all scan exits slow mode back to ALL
            clock.advance(Duration.ofSeconds(10));
            Claim recovery = cursor.next(new Claim(1, 1, false, 1L, 4, ""));
            assertThat(recovery.oldestAfter()).isNotNull();
            // Simulate wrapped scan starting from empty cursor completing fast (< 20ms)
            Claim fromStart = new Claim(1, 1, false, 1L, 4, "").from("", KeyedCursor.ALL, recovery.oldestAfter());
            cursor.claimed(fromStart, new Committed(Map.of(), List.of(), "", true, TimeUnit.MILLISECONDS.toNanos(2), null));
            Claim afterRecovery = cursor.next(new Claim(1, 1, false, 1L, 4, ""));
            assertThat(afterRecovery.after()).as("seed=%d should recover to ALL", seed).isEqualTo(KeyedCursor.ALL);
            assertThat(afterRecovery.oldestAfter()).isNull();
        }
    }
}
