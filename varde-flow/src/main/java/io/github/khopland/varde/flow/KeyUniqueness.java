package io.github.khopland.varde.flow;

import java.time.Duration;
import java.util.Objects;

/**
 * How long a run claims its business key. While a run claims a key, starting the same workflow with the same key
 * returns the existing run ({@link RunHandle#created()} is {@code false}) instead of starting another.
 *
 * <p>Each run keeps the uniqueness it was started with, and a start is deduplicated against every run whose claim
 * still holds.
 */
public sealed interface KeyUniqueness {

    /** The key is claimed for as long as the run exists (the default). */
    KeyUniqueness FOREVER = new Forever();

    /** The key is claimed only while the run is open (not yet completed, failed, cancelled or terminated). */
    KeyUniqueness WHILE_OPEN = new WhileOpen();

    /** The key is claimed while the run is open and for {@code window} after it finished. */
    static KeyUniqueness forDuration(Duration window) {
        return new ForDuration(window);
    }

    record Forever() implements KeyUniqueness {}

    record WhileOpen() implements KeyUniqueness {}

    record ForDuration(Duration window) implements KeyUniqueness {
        public ForDuration {
            Objects.requireNonNull(window, "window");
            if (window.isNegative() || window.isZero()) {
                throw new IllegalArgumentException("window must be > 0");
            }
        }
    }
}
