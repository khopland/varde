package io.github.khopland.varde;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/** Checks on arguments. Each names the argument in its message. */
final class Checks {

    /** Longer than anything runs, and short enough to count in nanoseconds, also a few times over. */
    private static final Duration FOREVER = Duration.ofDays(36_500);

    private Checks() {
    }

    static String notBlank(String value, String name) {
        if (Objects.requireNonNull(value, name).isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    /** The duration, or 100 years if it is longer, as {@code Duration.ofSeconds(Long.MAX_VALUE)} is, which stands for "no limit". */
    static Duration positive(Duration value, String name) {
        return capped(check(value, Objects.requireNonNull(value, name).isPositive(), name, "> 0"));
    }

    /** The same as {@link #positive}, and zero. */
    static Duration notNegative(Duration value, String name) {
        return capped(check(value, !Objects.requireNonNull(value, name).isNegative(), name, ">= 0"));
    }

    private static Duration capped(Duration value) {
        return value.compareTo(FOREVER) > 0 ? FOREVER : value;
    }

    static void atLeast(long min, long value, String name) {
        check(value, value >= min, name, ">= " + min);
    }

    /** For {@code toString}: how long a payload is, and not what is in it. */
    static String size(byte @Nullable [] payload) {
        return payload == null ? "null" : payload.length + " bytes";
    }

    /** For {@code toString}: the names of headers without their values, which can be secret. */
    static String names(Map<String, String> headers) {
        return headers.keySet().toString();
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
