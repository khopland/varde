package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.util.Objects;

/** Argument checks of the public API. */
final class Checks {

    private Checks() {}

    static void that(boolean valid, String problem) {
        if (!valid) {
            throw new IllegalArgumentException(problem);
        }
    }

    static String notBlank(String value, String name) {
        that(!Objects.requireNonNull(value, name).isBlank(), name + " must not be blank");
        return value;
    }

    static Duration positive(Duration value, String name) {
        that(Objects.requireNonNull(value, name).isPositive(), name + " must be > 0, not " + value);
        return value;
    }

    static Duration notNegative(Duration value, String name) {
        that(!Objects.requireNonNull(value, name).isNegative(), name + " must be >= 0, not " + value);
        return value;
    }

    static int atLeast(int min, int value, String name) {
        that(value >= min, name + " must be >= " + min + ", not " + value);
        return value;
    }
}
