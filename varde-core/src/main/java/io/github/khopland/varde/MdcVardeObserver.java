package io.github.khopland.varde;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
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
    public PushScope openPushScope(String topic) {
        Map<String, String> captured = new LinkedHashMap<>();
        for (String key : keys) {
            String value = MDC.get(key);
            if (value != null) {
                captured.put(META_PREFIX + key, value);
            }
        }
        return PushScope.of(captured);
    }

    @Override
    public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
        return restore(key -> systemMeta.get(META_PREFIX + key));
    }

    /**
     * Restores each key whose captured value is the same for every task in the batch (for example
     * a tenant all of them were pushed under) and clears the others, so no task's value is logged
     * as if it applied to the whole batch.
     */
    @Override
    public Scope openBatchExecutionScope(String topic, List<? extends Task<?>> tasks, List<Map<String, String>> systemMetas) {
        return restore(key -> {
            Set<@Nullable String> values = new HashSet<>();
            systemMetas.forEach(meta -> values.add(meta.get(META_PREFIX + key)));
            return values.size() == 1 ? values.iterator().next() : null;
        });
    }

    private Scope restore(Function<String, @Nullable String> valueFor) {
        Map<String, @Nullable String> previous = new HashMap<>(keys.size() * 2);
        for (String key : keys) {
            previous.put(key, MDC.get(key));
            put(key, valueFor.apply(key));
        }
        return () -> previous.forEach(MdcVardeObserver::put);
    }

    private static void put(String key, @Nullable String value) {
        if (value == null) {
            MDC.remove(key);
        } else {
            MDC.put(key, value);
        }
    }
}
