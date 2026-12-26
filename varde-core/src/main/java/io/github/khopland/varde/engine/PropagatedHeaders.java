package io.github.khopland.varde.engine;

import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicScope;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** The headers that work hands on to the work it starts, by name. Internal: not part of the public API. */
public record PropagatedHeaders(Set<String> names) {

    public PropagatedHeaders {
        names = Set.copyOf(names);
    }

    public static PropagatedHeaders of(Collection<HeaderKey<?>> keys) {
        return new PropagatedHeaders(keys.stream().map(HeaderKey::name).collect(Collectors.toSet()));
    }

    /** Those of {@code headers} that are handed on. */
    public Map<String, String> of(Map<String, String> headers) {
        if (names.isEmpty() || headers.isEmpty()) {
            return Map.of();
        }
        Map<String, String> found = new LinkedHashMap<>();
        headers.forEach((name, value) -> {
            if (names.contains(name)) {
                found.put(name, value);
            }
        });
        return found;
    }

    /** What new work on this thread gets: the headers of the task that runs here, and over them those of the scope. */
    public Map<String, String> here() {
        Task<?> task = names.isEmpty() ? null : TopicScope.current();
        return from(task != null ? task.headers() : Map.of());
    }

    /** What new work that comes from a task with the headers {@code parent} gets on this thread. */
    Map<String, String> from(Map<String, String> parent) {
        Map<String, String> inherited = of(parent);
        Map<String, String> scope = TopicScope.headers();
        return inherited.isEmpty() ? scope : scope.isEmpty() ? inherited : over(inherited, scope);
    }

    /** Both, and where they have the same name the ones in {@code over}. */
    public static Map<String, String> over(Map<String, String> under, Map<String, String> over) {
        Map<String, String> all = new LinkedHashMap<>(under);
        all.putAll(over);
        return all;
    }

    /** Adds {@code headers} to the drafts that don't say otherwise. */
    static <T> List<TaskDraft<T>> addTo(List<TaskDraft<T>> drafts, Map<String, String> headers) {
        return headers.isEmpty() ? drafts : drafts.stream().map(draft -> draft.headers().keySet().containsAll(headers.keySet())
            ? draft : draft.toBuilder().headers(over(headers, draft.headers())).build()).toList();
    }
}
