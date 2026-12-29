package io.github.khopland.varde;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.ToIntFunction;

import org.jspecify.annotations.Nullable;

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

    static Map<String, String> copyHeaders(@Nullable Map<String, String> headers) {
        Map<String, String> copy = headers == null ? Map.of() : new LinkedHashMap<>(headers);
        if (copy.entrySet().stream().anyMatch(entry -> entry.getKey() == null || entry.getValue() == null)) {
            throw new IllegalArgumentException("header keys and values must not be null");
        }
        return Collections.unmodifiableMap(copy);
    }
}
