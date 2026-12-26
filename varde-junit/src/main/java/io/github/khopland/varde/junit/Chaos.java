package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/**
 * What {@link VardeTester#withChaos} does to the tasks that run. A probability is that of one attempt, or for
 * {@link #jdbcErrors} of one statement or commit. Without other settings, all kinds are on except {@link #jitter}.
 *
 * <p>The seed, the topic, the identifier, the number of the attempt and what it does decide together, so the same seed does
 * the same to the same tasks. It does not decide which thread runs first, or which tasks a batch handler gets together.
 */
public final class Chaos {

    /** Replaces the seed of every {@link Chaos}, to repeat a test that failed: {@code -Dvarde.test.chaosSeed=42}. */
    public static final String SEED_PROPERTY = "varde.test.chaosSeed";

    final long seed;
    double duplicates = 0.25;
    double lostLeases = 0.05;
    double lateStarts = 0.25;
    double jdbcErrors = 0.1;
    Duration latest = Duration.ofSeconds(10);
    Duration jitter = Duration.ZERO;

    private Chaos(long seed) {
        this.seed = Long.getLong(SEED_PROPERTY, seed);
    }

    public static Chaos seeded(long seed) {
        return new Chaos(seed);
    }

    /** Takes another seed each time. A test that fails says which it was. */
    public static Chaos random() {
        return new Chaos(ThreadLocalRandom.current().nextInt(1, 1_000_000));
    }

    /** All kinds off, to turn on some. */
    public Chaos nothing() {
        return duplicateDeliveries(0).lostLeases(0).lateStarts(0).jdbcErrors(0).jitter(Duration.ZERO);
    }

    /** Loses the commit of an attempt that is done, so the task runs again. */
    public Chaos duplicateDeliveries(double probability) {
        duplicates = checked(probability);
        return this;
    }

    /**
     * Takes the lease from the node when an attempt begins. All that the node runs is interrupted and runs again. At most
     * three times, since a task that has lost five nodes is dead-lettered.
     */
    public Chaos lostLeases(double probability) {
        lostLeases = checked(probability);
        return this;
    }

    /**
     * Puts an attempt off for up to 10 seconds of the test's clock, so that tasks, and the signals and timers of workflows,
     * come late. Tasks may then run in another order, but not where Varde promises one, as for the signals to a run.
     */
    public Chaos lateStarts(double probability) {
        lateStarts = checked(probability);
        return this;
    }

    /** {@link #lateStarts(double)} for up to {@code latest}. */
    public Chaos lateStarts(double probability, Duration latest) {
        if (latest.toMillis() < 1) {
            throw new IllegalArgumentException("latest must be at least a millisecond");
        }
        this.latest = latest;
        return lateStarts(probability);
    }

    /**
     * Lets statements and commits of handlers and commit hooks fail with a deadlock, which rolls their transaction back. If
     * the handler asks for a retry or lets the exception through, that attempt does not count.
     */
    public Chaos jdbcErrors(double probability) {
        jdbcErrors = checked(probability);
        return this;
    }

    /** Lets each statement and commit of handlers and commit hooks wait for up to {@code most}, in real time. */
    public Chaos jitter(Duration most) {
        jitter = Objects.requireNonNull(most, "most");
        return this;
    }

    private static double checked(double probability) {
        if (!(probability >= 0 && probability <= 1)) {
            throw new IllegalArgumentException("A probability must be between 0 and 1, not " + probability);
        }
        return probability;
    }
}
