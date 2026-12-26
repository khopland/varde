package io.github.khopland.varde;

import java.time.Duration;
import java.util.Objects;
import java.util.function.ToIntFunction;

/** Checks on arguments. Each names the argument in its message. */
final class Checks {

    private Checks() {
    }

    static String notBlank(String value, String name) {
        if (Objects.requireNonNull(value, name).isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    static Duration positive(Duration value, String name) {
        return check(value, Objects.requireNonNull(value, name).isPositive(), name, "> 0");
    }

    static Duration notNegative(Duration value, String name) {
        return check(value, !Objects.requireNonNull(value, name).isNegative(), name, ">= 0");
    }

    static void atLeast(long min, long value, String name) {
        check(value, value >= min, name, ">= " + min);
    }

    static void between(long min, long max, long value, String name) {
        check(value, value >= min && value <= max, name, "from " + min + " to " + max);
    }

    /** The value of an enum that is stored as {@code code}. */
    static <E extends Enum<E>> E ofCode(E[] values, ToIntFunction<E> codeOf, int code) {
        for (E value : values) {
            if (codeOf.applyAsInt(value) == code) {
                return value;
            }
        }
        throw new IllegalArgumentException("Unknown " + values[0].getDeclaringClass().getSimpleName() + " code: " + code);
    }

    private static <V> V check(V value, boolean valid, String name, String range) {
        if (!valid) {
            throw new IllegalArgumentException(name + " must be " + range + ", got " + value);
        }
        return value;
    }
}
