package io.github.khopland.varde;

import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;
import org.slf4j.MDC;

/** Has the propagated headers of a task in the SLF4J MDC while it runs. */
final class HeaderMdcObserver implements VardeObserver {

    /** MDC keys by the name of the header. */
    private final Map<String, String> mdcKeys = new LinkedHashMap<>();

    private HeaderMdcObserver(Collection<HeaderKey<?>> keys) {
        for (HeaderKey<?> key : keys) {
            if (key.mdcKey() != null) {
                mdcKeys.put(key.name(), key.mdcKey());
            }
        }
    }

    /** Returns null if no key has an MDC key. */
    static @Nullable VardeObserver of(Collection<HeaderKey<?>> keys) {
        HeaderMdcObserver observer = new HeaderMdcObserver(keys);
        return observer.mdcKeys.isEmpty() ? null : observer;
    }

    /** Leaves alone what the task has no header for: another observer may have put it there. */
    @Override
    public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
        return open(task.headers(), false);
    }

    /** Has the headers that are the same for the whole batch, so that none is logged for a task it is not of. */
    @Override
    public Scope openBatchExecutionScope(String topic, List<? extends Task<?>> tasks, List<Map<String, String>> systemMetas) {
        Map<String, String> shared = new HashMap<>(tasks.getFirst().headers());
        tasks.forEach(task -> shared.entrySet().removeIf(e -> !Objects.equals(e.getValue(), task.headers().get(e.getKey()))));
        return open(shared, false);
    }

    @Override
    public Scope openHeaderScope(Map<String, String> headers) {
        return open(headers, true);
    }

    private Scope open(Map<String, String> headers, boolean clearOthers) {
        Map<String, @Nullable String> previous = new HashMap<>();
        mdcKeys.forEach((header, mdcKey) -> {
            String value = headers.get(header);
            if (value != null || clearOthers) {
                previous.put(mdcKey, MDC.get(mdcKey));
                put(mdcKey, value);
            }
        });
        return previous.isEmpty() ? Scope.NOOP : () -> previous.forEach(HeaderMdcObserver::put);
    }

    private static void put(String key, @Nullable String value) {
        if (value == null) {
            MDC.remove(key);
        } else {
            MDC.put(key, value);
        }
    }
}
