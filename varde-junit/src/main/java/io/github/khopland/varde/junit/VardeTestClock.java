package io.github.khopland.varde.junit;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;

/**
 * Movable simulated DB clock for Varde tests. Pass it to
 * {@link Varde.Builder#clockOffsetSupplier(Supplier)}, then {@link #attach(Varde)} the built engine
 * so clock moves also shift the node's lease under the heartbeat lock and never fence the node.
 */
public final class VardeTestClock implements Supplier<Duration> {

    private final AtomicReference<Duration> offset = new AtomicReference<>(Duration.ZERO);
    private volatile @Nullable VardeEngine engine;

    /** Current offset added to Postgres's clock. */
    @Override
    public Duration get() {
        return offset.get();
    }

    /** Binds the engine whose node lease follows the simulated clock. */
    public void attach(Varde varde) {
        this.engine = varde instanceof VardeEngine e ? e : null;
    }

    /** Advances the simulated clock, shifting the live node lease and running one housekeeping pass. */
    public void advance(Duration delta) {
        Objects.requireNonNull(delta, "delta");
        VardeEngine e = engine;
        if (e != null) {
            e.testHooks().advanceSimulatedClock(delta, () -> offset.updateAndGet(cur -> cur.plus(delta)));
        } else {
            offset.updateAndGet(cur -> cur.plus(delta));
        }
    }

    /** Advances the simulated clock without renewing the node lease (to test lease expiry and fencing). */
    public void advanceWithoutHeartbeat(Duration delta) {
        Objects.requireNonNull(delta, "delta");
        offset.updateAndGet(cur -> cur.plus(delta));
        VardeEngine e = engine;
        if (e != null) {
            e.runHousekeepingOnce();
        }
    }

    /** Moves the simulated clock back to real time, shifting the live node lease back with it. */
    public void reset() {
        Duration current = offset.get();
        if (current.isZero()) {
            return;
        }
        VardeEngine e = engine;
        if (e != null) {
            e.testHooks().advanceSimulatedClock(current.negated(), () -> offset.set(Duration.ZERO));
        } else {
            offset.set(Duration.ZERO);
        }
    }

    /** Moves the simulated clock to {@code target}, shifting the live node lease with it. */
    public void setTo(Instant target) {
        Objects.requireNonNull(target, "target");
        VardeEngine e = engine;
        if (e != null) {
            Duration delta = Duration.between(e.testHooks().now(), target);
            if (!delta.isZero()) {
                advance(delta);
            }
        } else {
            offset.set(Duration.between(Instant.now(), target));
        }
    }
}
