package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import io.github.khopland.varde.HeaderKey;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * When to start a run, for how long its business key is taken, and its headers. Each method returns a changed copy:
 * {@code StartOptions.defaults().delay(Duration.ofHours(1))}.
 */
@Experimental
public record StartOptions(
    @Nullable Duration delay, @Nullable Instant runAt, @Nullable KeyUniqueness keyUniqueness, Map<String, String> headers
) {

    private static final StartOptions DEFAULTS = new StartOptions(null, null, null);

    public StartOptions {
        headers = Map.copyOf(headers);
    }

    public StartOptions(@Nullable Duration delay, @Nullable Instant runAt, @Nullable KeyUniqueness keyUniqueness) {
        this(delay, runAt, keyUniqueness, Map.of());
    }

    /** Starts at once, with the {@link WorkflowOptions#keyUniqueness} of the workflow. */
    public static StartOptions defaults() {
        return DEFAULTS;
    }

    public StartOptions delay(Duration time) {
        return new StartOptions(Checks.notNegative(time, "delay"), null, keyUniqueness, headers);
    }

    public StartOptions runAt(Instant time) {
        return new StartOptions(null, time, keyUniqueness, headers);
    }

    public StartOptions keyUniqueness(KeyUniqueness uniqueness) {
        return new StartOptions(delay, runAt, uniqueness, headers);
    }

    /**
     * Gives the run a header, which {@link Flow#header} reads. It wins over one that the run would get from the task or run
     * that starts it.
     */
    public <V> StartOptions header(HeaderKey<V> key, V value) {
        return header(Objects.requireNonNull(key, "key").name(), key.encode(value));
    }

    public StartOptions header(String name, String value) {
        Map<String, String> all = new LinkedHashMap<>(headers);
        all.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(value, "value"));
        return new StartOptions(delay, runAt, keyUniqueness, all);
    }

    /** When the run starts, or null for now. */
    @Nullable Instant startsAt(Instant now) {
        Instant at = delay != null ? now.plus(delay) : runAt;
        return at != null && at.isAfter(now) ? at : null;
    }
}
