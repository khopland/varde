package io.github.khopland.varde;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;
import org.slf4j.MDC;

/**
 * Propagates selected SLF4J MDC keys (e.g. {@code correlationId}, {@code tenantId}) across task
 * boundaries via {@code system_meta} without mutating user {@link Task#headers()}.
 */
final class MdcVardeObserver implements VardeObserver {

    static final String META_PREFIX = "mdc.";

    private final List<String> keys;

    MdcVardeObserver(Collection<String> keys) {
        Objects.requireNonNull(keys, "keys");
        for (String key : keys) {
            if (Objects.requireNonNull(key, "MDC key").isBlank()) {
                throw new IllegalArgumentException("MDC keys must not be blank");
            }
        }
        this.keys = List.copyOf(new LinkedHashSet<>(keys));
    }

    @Override
    public Map<String, String> captureSystemMeta(String topic) {
        if (keys.isEmpty()) {
            return Map.of();
        }
        Map<String, String> captured = null;
        for (String key : keys) {
            String value = MDC.get(key);
            if (value != null) {
                if (captured == null) {
                    captured = new LinkedHashMap<>();
                }
                captured.put(META_PREFIX + key, value);
            }
        }
        return captured != null ? Collections.unmodifiableMap(captured) : Map.of();
    }

    @Override
    public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
        if (keys.isEmpty()) {
            return Scope.NOOP;
        }
        return restore(key -> systemMeta.get(META_PREFIX + key));
    }

    /**
     * Restores each key whose captured value is the same for every task in the batch (for example
     * a tenant all of them were pushed under) and clears the others, so no task's value is logged
     * as if it applied to the whole batch.
     */
    @Override
    public Scope openBatchExecutionScope(String topic, List<? extends Task<?>> tasks, List<Map<String, String>> systemMetas) {
        if (keys.isEmpty() || systemMetas.isEmpty()) {
            return Scope.NOOP;
        }
        return restore(key -> {
            String metaKey = META_PREFIX + key;
            String first = systemMetas.getFirst().get(metaKey);
            if (first == null) {
                return null;
            }
            for (int i = 1; i < systemMetas.size(); i++) {
                if (!first.equals(systemMetas.get(i).get(metaKey))) {
                    return null;
                }
            }
            return first;
        });
    }

    private Scope restore(Function<String, @Nullable String> valueFor) {
        Map<String, @Nullable String> previous = new HashMap<>(keys.size() * 2);
        for (String key : keys) {
            previous.put(key, MDC.get(key));
            String value = valueFor.apply(key);
            if (value == null) {
                MDC.remove(key);
            } else {
                MDC.put(key, value);
            }
        }
        return () -> previous.forEach((key, value) -> {
            if (value == null) {
                MDC.remove(key);
            } else {
                MDC.put(key, value);
            }
        });
    }
}
