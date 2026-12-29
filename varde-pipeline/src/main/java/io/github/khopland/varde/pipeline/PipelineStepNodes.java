package io.github.khopland.varde.pipeline;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.extension.ClaimSender;

/**
 * Factories for the {@link PipelineRuntime.Node}s and step adapters backing {@link Pipeline.StepBuilder}.
 */
final class PipelineStepNodes {

    private PipelineStepNodes() {
    }

    static <T> PipelineRuntime.Node<T> each(String name, int limit, Pipeline.TaskStep<T> step) {
        Objects.requireNonNull(step, "step");
        return run -> run.each(name, limit, (slot, task) ->
            run.applyDecision(slot, name, step.run(task, run.context())));
    }

    static <T> Pipeline.TaskStep<T> goOnAfter(Pipeline.TaskAction<T> action) {
        Objects.requireNonNull(action, "action");
        return (task, ctx) -> {
            action.run(task, ctx);
            return Decision.success();
        };
    }

    static <T> PipelineRuntime.Node<T> batch(String name, Pipeline.BatchStep<T> step) {
        Objects.requireNonNull(step, "step");
        return run -> run.bulk(name, slots -> {
            Map<Long, Decision> out = step.run(run.tasks(slots), run.context());
            if (out == null) {
                throw new VardeException("Pipeline step '" + name + "' returned null");
            }
            // Looks at every entry first, so that a bad map never leaves the batch half decided
            run.requireOwnTasks(name, out.keySet());
            for (Task<T> task : run.tasks(slots)) {
                if (out.containsKey(task.id()) && out.get(task.id()) == null) {
                    throw new VardeException("Pipeline step '" + name + "' returned null for task " + task.id());
                }
            }
            slots.forEach(slot -> run.applyDecision(slot, name, out.getOrDefault(run.task(slot).id(), Decision.success())));
        });
    }

    static <T> PipelineRuntime.Node<T> prefetch(String name, Pipeline.BatchAction<T> action) {
        Objects.requireNonNull(action, "action");
        return run -> run.bulk(name, slots -> action.run(run.tasks(slots), run.context()));
    }

    static <T> PipelineRuntime.Node<T> parallel(List<PipelineSteps<T>> branches) {
        List<List<PipelineRuntime.Node<T>>> nodes = branches.stream().map(PipelineSteps::branchNodes).toList();
        return run -> run.parallel(nodes);
    }

    static <T, M> Pipeline.TaskAction<T> sendAtEnd(
        Class<? extends ClaimSender<M>> sender,
        Pipeline.MessageFactory<T, M> message
    ) {
        Objects.requireNonNull(message, "message");
        return (task, ctx) -> {
            M m = message.create(task, ctx);
            if (m != null) {
                task.context(sender).add(task, m);
            }
        };
    }

    static <T> PipelineRuntime.Node<T> deduplicateBy(String name, Pipeline.KeyExtractor<T> key) {
        Objects.requireNonNull(key, "key");
        return run -> {
            Map<Object, Integer> latest = new HashMap<>();
            run.each(name, 1, (slot, task) -> {
                Object k = key.key(task, run.context());
                Integer other = k != null ? latest.get(k) : null;
                boolean older = other != null && task.id() < run.task(other).id();
                if (other != null) {
                    run.applyDecision(older ? slot : other, name, Decision.filtered("duplicate in batch"));
                }
                if (k != null && !older) {
                    latest.put(k, slot);
                }
            });
        };
    }

    static <T> Pipeline.TaskStep<T> skipIf(String reason, Pipeline.TaskPredicate<T> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        Decision skip = Decision.filtered(reason);
        return (task, ctx) -> predicate.test(task, ctx) ? skip : Decision.success();
    }

    static <T> Pipeline.TaskAction<T> sameKey(TopicRef<Void> topic) {
        Objects.requireNonNull(topic, "topic");
        return (task, _) -> task.sameKey(topic);
    }

    static <T, C> Pipeline.TaskAction<T> sameKey(TopicRef<C> topic, Pipeline.PayloadFactory<T, C> payload) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(payload, "payload");
        return (task, ctx) -> {
            C value = payload.create(task, ctx);
            if (value != null) {
                task.sameKey(topic, value);
            }
        };
    }

    static <T, C> Pipeline.TaskAction<T> push(Pipeline.DraftFactory<T, C> draft) {
        Objects.requireNonNull(draft, "draft");
        return (task, ctx) -> {
            TaskDraft<C> next = draft.create(task, ctx);
            if (next != null) {
                task.push(next);
            }
        };
    }

    static <T> Pipeline.TaskAction<T> onCommit(Pipeline.CommitStep<T> step) {
        Objects.requireNonNull(step, "step");
        return (task, ctx) -> task.onCommit(conn -> step.run(conn, task, ctx));
    }

    static <T> PipelineRuntime.Node<T> onCommitBatch(String name, Pipeline.BatchCommitStep<T> step) {
        Objects.requireNonNull(step, "step");
        return run -> run.bulk(name, slots -> run.task(slots.getFirst())
            .context(PipelineRuntime.BatchCommits.class).stage(step, run.tasks(slots), run.context()));
    }
}
