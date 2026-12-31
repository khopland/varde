package io.github.khopland.varde.engine;

import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.VardeAdmin.Outcome;
import io.github.khopland.varde.VardeAdmin.QueueState;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.stream.LongStream;
import org.jspecify.annotations.Nullable;

/** The tasks that an admin call means: some ids, perhaps only on one topic, or what a {@link TaskSelector} picks. */
final class AdminTarget {

    static final short DEAD = TaskStore.DEAD;

    private final SelectorScope scope;
    private final @Nullable String topic;
    private final @Nullable List<Long> ids;
    private final @Nullable TaskSelector selector;

    private AdminTarget(SelectorScope scope, @Nullable String topic, @Nullable List<Long> ids, @Nullable TaskSelector selector) {
        this.scope = scope;
        this.topic = topic;
        this.ids = ids;
        this.selector = selector;
    }

    static AdminTarget ids(SelectorScope scope, @Nullable String topic, long... taskIds) {
        return new AdminTarget(scope, topic, LongStream.of(taskIds).sorted().boxed().toList(), null);
    }

    /** What is in the queue, on one topic or on all of them. */
    static AdminTarget queued(@Nullable String topic, @Nullable QueueState state, long afterTaskId) {
        return new AdminTarget(SelectorScope.QUEUE, topic, null,
            TaskSelector.builder(topic != null ? topic : "any").state(state).afterTaskId(afterTaskId).limit(1).build());
    }

    static AdminTarget of(SelectorScope scope, TaskSelector selector) {
        return of(scope, selector, Objects.requireNonNull(selector, "selector").state() == QueueState.SUSPENDED);
    }

    /** {@code suspended} says that only suspended tasks can match, which have a reason to search. */
    static AdminTarget of(SelectorScope scope, TaskSelector selector, boolean suspended) {
        boolean queue = scope == SelectorScope.QUEUE;
        List<String> unusable = new ArrayList<>();
        if (!queue && selector.state() != null) {
            unusable.add("state");
        }
        if (queue && selector.errorContains() != null && !suspended) {
            unusable.add("errorContains");
        }
        if (scope != SelectorScope.DEAD_LETTER && (selector.deadAfter() != null || selector.deadBefore() != null)) {
            unusable.add("deadAfter/deadBefore");
        }
        if (scope != SelectorScope.DEAD_LETTER && selector.errorSignature() != null) {
            unusable.add("errorSignature");
        }
        if (scope != SelectorScope.OUTCOME && (selector.completedAfter() != null || selector.completedBefore() != null)) {
            unusable.add("completedBetween");
        }
        if (scope != SelectorScope.OUTCOME && selector.outcome() != null) {
            unusable.add("outcome");
        }
        if (!unusable.isEmpty()) {
            String what = queue ? "queued-task" : scope == SelectorScope.DEAD_LETTER ? "dead-letter" : "replay";
            throw new IllegalArgumentException("Selector filters " + unusable + " do not apply to " + what + " operations");
        }
        return new AdminTarget(scope, selector.topic(), null, selector);
    }

    /** Whether to skip rows that others have locked; someone who names a task wants that one. */
    boolean isBulk() {
        return selector != null;
    }

    boolean isEmpty() {
        return ids != null && ids.isEmpty();
    }

    /** Sets the parameters of {@code admin/selector.sql}. */
    Db.Call bind(Db.Call call) {
        TaskSelector s = selector != null ? selector : TaskSelector.builder("any").limit(TaskSelector.MAX_LIMIT).build();
        Outcome outcome = s.outcome();
        List<Short> outcomes = scope == SelectorScope.DEAD_LETTER ? List.of(DEAD)
            : outcome != null ? List.of(outcome.code()) : Arrays.stream(Outcome.values()).map(Outcome::code).toList();
        return call.set("topic", topic).set("ids", ids).set("limit", selector != null ? s.limit() : null)
            .set("after", s.afterTaskId()).set("before", s.beforeTaskId() > 0 ? s.beforeTaskId() : null)
            .set("identifier", s.identifier()).set("headers", s.headers().isEmpty() ? null : HeadersJson.encode(s.headers()))
            .set("created_from", s.createdAfter()).set("created_to", s.createdBefore()).set("error", s.errorContains())
            .set("error_signature", s.errorSignature())
            .set("state", s.state() != null ? s.state().code() : null).set("outcomes", outcomes)
            .set("finished_from", scope == SelectorScope.DEAD_LETTER ? s.deadAfter() : s.completedAfter())
            .set("finished_to", scope == SelectorScope.DEAD_LETTER ? s.deadBefore() : s.completedBefore());
    }
}
