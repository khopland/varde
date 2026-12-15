package io.github.khopland.varde;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Audit and observability hook notified after every mutating {@link VardeAdmin} operation commits.
 *
 * <p>Register one or more observers with {@link Varde.Builder#adminObserver(VardeAdminObserver)} (or as
 * Spring {@code @Bean}s when using {@code varde-spring-boot-starter}). Attribute operations to a caller
 * using {@link VardeAdmin#withActor(String)} or a thread-scoped
 * {@link Varde.Builder#adminActorResolver(java.util.function.Supplier)}.
 *
 * <p>Observers are invoked synchronously on the calling thread after the database transaction commits.
 * Exceptions thrown by an observer are logged and swallowed so an audit sink failure never masks a
 * committed admin action.
 */
@FunctionalInterface
public interface VardeAdminObserver {

    VardeAdminObserver NOOP = _ -> {};

    /** Called once after a mutating {@link VardeAdmin} operation completes. */
    void onAdminAction(Event event);

    /** Mutating operation performed through {@link VardeAdmin}. */
    enum Action {
        REVIVE_DEAD_LETTERS,
        REVIVE_WITH_PAYLOAD,
        DISCARD_DEAD_LETTERS,
        RUN_NOW,
        CANCEL,
        RESCHEDULE,
        REPRIORITIZE,
        PAUSE,
        RESUME,
        DELETE_TOPIC,
        REPLAY,
        SET_RATE_LIMIT,
        CLEAR_RATE_LIMIT
    }

    /**
     * Immutable audit record of one {@link VardeAdmin} mutation.
     *
     * @param actor      caller identity from {@link VardeAdmin#withActor(String)} or
     *                   {@link Varde.Builder#adminActorResolver}, or {@code null} if unset
     * @param action     the mutating operation that was executed
     * @param topic      target topic name for topic-scoped or selector-scoped operations, or {@code null}
     *                   for id-only operations that may span topics
     * @param selector   the {@link VardeAdmin.Selector} for bulk selector operations, or {@code null}
     * @param taskIds    explicit task ids passed to id-based operations (empty for topic/selector operations)
     * @param affected   number of rows affected ({@code 0} when no rows matched; for {@link Action#DELETE_TOPIC},
     *                   includes the topic row plus deleted dead letters and outcomes)
     * @param occurredAt wall-clock timestamp when the operation finished
     * @param details    non-sensitive action metadata (for example {@code runAt}, {@code priority},
     *                   {@code newTaskId}, {@code permits}/{@code per}/{@code burst}); never contains raw task
     *                   payload bytes
     */
    record Event(
        @Nullable String actor,
        Action action,
        @Nullable String topic,
        VardeAdmin.@Nullable Selector selector,
        List<Long> taskIds,
        long affected,
        Instant occurredAt,
        Map<String, String> details
    ) {
        public Event {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(taskIds, "taskIds");
            Objects.requireNonNull(occurredAt, "occurredAt");
            Objects.requireNonNull(details, "details");
            taskIds = List.copyOf(taskIds);
            details = Map.copyOf(details);
        }
    }

    /** Combines multiple observers; every observer runs even if an earlier one throws. */
    static VardeAdminObserver composite(List<VardeAdminObserver> observers) {
        List<VardeAdminObserver> copy = List.copyOf(observers);
        if (copy.isEmpty()) {
            return NOOP;
        }
        if (copy.size() == 1) {
            return copy.getFirst();
        }
        return event -> {
            RuntimeException first = null;
            for (VardeAdminObserver obs : copy) {
                try {
                    obs.onAdminAction(event);
                } catch (RuntimeException e) {
                    if (first == null) {
                        first = e;
                    } else {
                        first.addSuppressed(e);
                    }
                }
            }
            if (first != null) {
                throw first;
            }
        };
    }
}
