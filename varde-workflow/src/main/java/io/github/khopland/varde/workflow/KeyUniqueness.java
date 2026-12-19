package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * How long a workflow run claims its business key against duplicate starts.
 */
public final class KeyUniqueness {

    /** A business key can only be started once for the workflow (even after completion). */
    public static final KeyUniqueness FOREVER = new KeyUniqueness(Mode.FOREVER, null);

    /** A business key is unique while a run is open; a new run may start once the previous run finishes. */
    public static final KeyUniqueness WHILE_OPEN = new KeyUniqueness(Mode.WHILE_OPEN, null);

    enum Mode {
        FOREVER((short) 0),
        WHILE_OPEN((short) 1),
        FOR_DURATION((short) 2);

        private final short code;

        Mode(short code) {
            this.code = code;
        }

        short code() {
            return code;
        }
    }

    private final Mode mode;
    private final @Nullable Duration window;

    private KeyUniqueness(Mode mode, @Nullable Duration window) {
        this.mode = mode;
        this.window = window;
    }

    /** A business key remains claimed while open and for {@code window} after the run finishes. */
    public static KeyUniqueness forDuration(Duration window) {
        Objects.requireNonNull(window, "window");
        if (window.isNegative() || window.isZero()) {
            throw new IllegalArgumentException("window must be > 0");
        }
        return new KeyUniqueness(Mode.FOR_DURATION, window);
    }

    Mode mode() {
        return mode;
    }

    short modeCode() {
        return mode.code();
    }

    @Nullable Duration window() {
        return window;
    }

    @Nullable Long windowMillis() {
        return window == null ? null : window.toMillis();
    }

    @Override
    public boolean equals(@Nullable Object o) {
        return this == o || (o instanceof KeyUniqueness other && mode == other.mode && Objects.equals(window, other.window));
    }

    @Override
    public int hashCode() {
        return Objects.hash(mode, window);
    }

    @Override
    public String toString() {
        return window == null ? mode.name() : "FOR_DURATION(" + window + ")";
    }
}
