package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TypeRef;

import org.jspecify.annotations.Nullable;

/** Internal compiled AST nodes of a {@link Workflow} durable pipeline. */
final class WorkflowNodes {

    private WorkflowNodes() {}

    record OutputSlot(Class<?> rawClass, TypeRef<?> typeRef, @Nullable String qualifier) {
        static <C> OutputSlot of(Class<C> type) {
            return new OutputSlot(type, TypeRef.of(type), null);
        }

        static <C> OutputSlot of(Workflow.Key<C> key) {
            return new OutputSlot(key.rawClass(), key.typeRef(), key.name());
        }

        Workflow.Context.Slot toContextSlot() {
            return new Workflow.Context.Slot(rawClass, qualifier);
        }

        String slotDescriptor() {
            return qualifier == null ? rawClass.getName() : rawClass.getName() + "#" + qualifier;
        }
    }

    record CompensationSpec<I>(String name, Workflow.RunAction<I> action) {}

    sealed interface Node<I> {
        String name();

        String kindLabel();

        boolean isBatch();

        @Nullable CompensationSpec<I> compensation();

        default StepDescriptor describe(String path) {
            CompensationSpec<I> comp = compensation();
            return new StepDescriptor(path, name(), kindLabel(), isBatch(), comp != null ? comp.name() : null, List.of());
        }
    }

    static final class PerRunStep<I, V> implements Node<I> {
        final String name;
        final @Nullable OutputSlot outputSlot;
        final Workflow.RunStep<I, V> fn;
        final boolean concurrent;
        final int maxConcurrency; // <= 0 means use WorkflowOptions.stepConcurrency
        StepOptions options;
        Workflow.@Nullable RunErrorHandler<I> errorHandler;
        @Nullable CompensationSpec<I> compensation;

        PerRunStep(
            String name,
            @Nullable OutputSlot outputSlot,
            Workflow.RunStep<I, V> fn,
            boolean concurrent,
            int maxConcurrency
        ) {
            this.name = name;
            this.outputSlot = outputSlot;
            this.fn = fn;
            this.concurrent = concurrent;
            this.maxConcurrency = maxConcurrency;
            this.options = StepOptions.defaults();
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return concurrent ? "STEP_CONCURRENT" : "STEP"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return compensation; }
    }

    static final class DecisionStep<I> implements Node<I> {
        final String name;
        final Workflow.RunDecision<I> fn;
        StepOptions options = StepOptions.defaults();
        Workflow.@Nullable RunErrorHandler<I> errorHandler;
        @Nullable CompensationSpec<I> compensation;

        DecisionStep(String name, Workflow.RunDecision<I> fn) {
            this.name = name;
            this.fn = fn;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "DECISION"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return compensation; }
    }

    static final class BatchStepNode<I, V> implements Node<I> {
        final String name;
        final @Nullable OutputSlot outputSlot;
        final Workflow.BatchStep<I, V> fn;
        StepOptions options = StepOptions.defaults();
        Workflow.@Nullable RunErrorHandler<I> errorHandler;
        @Nullable CompensationSpec<I> compensation;

        BatchStepNode(String name, @Nullable OutputSlot outputSlot, Workflow.BatchStep<I, V> fn) {
            this.name = name;
            this.outputSlot = outputSlot;
            this.fn = fn;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "STEP_BATCH"; }
        @Override public boolean isBatch() { return true; }
        @Override public @Nullable CompensationSpec<I> compensation() { return compensation; }
    }

    static final class BatchDecisionNode<I> implements Node<I> {
        final String name;
        final Workflow.BatchDecision<I> fn;
        StepOptions options = StepOptions.defaults();
        Workflow.@Nullable RunErrorHandler<I> errorHandler;
        @Nullable CompensationSpec<I> compensation;

        BatchDecisionNode(String name, Workflow.BatchDecision<I> fn) {
            this.name = name;
            this.fn = fn;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "DECISION_BATCH"; }
        @Override public boolean isBatch() { return true; }
        @Override public @Nullable CompensationSpec<I> compensation() { return compensation; }
    }

    static final class PrefetchNode<I> implements Node<I> {
        final String name;
        final Workflow.BatchAction<I> fn;

        PrefetchNode(String name, Workflow.BatchAction<I> fn) {
            this.name = name;
            this.fn = fn;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "PREFETCH"; }
        @Override public boolean isBatch() { return true; }
        @Override public @Nullable CompensationSpec<I> compensation() { return null; }
    }

    static final class TransactStep<I, V> implements Node<I> {
        final String name;
        final @Nullable OutputSlot outputSlot;
        final Workflow.RunTxStep<I, V> fn;
        StepOptions options = StepOptions.defaults();
        Workflow.@Nullable RunErrorHandler<I> errorHandler;
        @Nullable CompensationSpec<I> compensation;

        TransactStep(String name, @Nullable OutputSlot outputSlot, Workflow.RunTxStep<I, V> fn) {
            this.name = name;
            this.outputSlot = outputSlot;
            this.fn = fn;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "TRANSACT"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return compensation; }
    }

    static final class TransactBatchStep<I, V> implements Node<I> {
        final String name;
        final @Nullable OutputSlot outputSlot;
        final Workflow.BatchTxStep<I, V> fn;
        StepOptions options = StepOptions.defaults();
        Workflow.@Nullable RunErrorHandler<I> errorHandler;
        @Nullable CompensationSpec<I> compensation;

        TransactBatchStep(String name, @Nullable OutputSlot outputSlot, Workflow.BatchTxStep<I, V> fn) {
            this.name = name;
            this.outputSlot = outputSlot;
            this.fn = fn;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "TRANSACT_BATCH"; }
        @Override public boolean isBatch() { return true; }
        @Override public @Nullable CompensationSpec<I> compensation() { return compensation; }
    }

    static final class SleepNode<I> implements Node<I> {
        final String name;
        final Workflow.@Nullable RunStep<I, Duration> durationFn;
        final Workflow.@Nullable RunStep<I, Instant> untilFn;

        SleepNode(String name, Workflow.@Nullable RunStep<I, Duration> durationFn,
                  Workflow.@Nullable RunStep<I, Instant> untilFn) {
            this.name = name;
            this.durationFn = durationFn;
            this.untilFn = untilFn;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "SLEEP"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return null; }
    }

    static final class AwaitSignalNode<I, S> implements Node<I> {
        final String name;
        final Class<S> signalType;
        final OutputSlot outputSlot;
        final @Nullable Duration timeout;
        Workflow.@Nullable SignalFilter<I, S> filter;
        Workflow.@Nullable RunDecision<I> onTimeout;

        AwaitSignalNode(String name, Class<S> signalType, OutputSlot outputSlot, @Nullable Duration timeout) {
            this.name = name;
            this.signalType = signalType;
            this.outputSlot = outputSlot;
            this.timeout = timeout;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "AWAIT_SIGNAL"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return null; }
    }

    static final class AwaitAnyNode<I> implements Node<I> {
        final String name;
        final OutputSlot outputSlot;
        final List<Wait> waits;

        AwaitAnyNode(String name, OutputSlot outputSlot, List<Wait> waits) {
            this.name = name;
            this.outputSlot = outputSlot;
            this.waits = List.copyOf(waits);
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "AWAIT_ANY"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return null; }
    }

    static final class WhenNode<I> implements Node<I> {
        final String name;
        final Workflow.RunPredicate<I> condition;
        final List<Node<I>> thenNodes;
        List<Node<I>> elseNodes = List.of();

        WhenNode(String name, Workflow.RunPredicate<I> condition, List<Node<I>> thenNodes) {
            this.name = name;
            this.condition = condition;
            this.thenNodes = List.copyOf(thenNodes);
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "WHEN"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return null; }

        @Override
        public StepDescriptor describe(String path) {
            List<StepDescriptor> kids = new java.util.ArrayList<>();
            for (Node<I> n : thenNodes) {
                kids.add(n.describe(path + "/then/" + n.name()));
            }
            for (Node<I> n : elseNodes) {
                kids.add(n.describe(path + "/else/" + n.name()));
            }
            return new StepDescriptor(path, name, kindLabel(), false, null, kids);
        }
    }

    static final class ParallelNode<I> implements Node<I> {
        final String name;
        final List<List<Node<I>>> branches;
        final boolean race;

        ParallelNode(String name, List<List<Node<I>>> branches, boolean race) {
            this.name = name;
            this.branches = branches.stream().map(List::copyOf).toList();
            this.race = race;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return race ? "RACE" : "PARALLEL"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return null; }

        @Override
        public StepDescriptor describe(String path) {
            List<StepDescriptor> kids = new java.util.ArrayList<>();
            for (int i = 0; i < branches.size(); i++) {
                String bp = path + "/" + i;
                for (Node<I> n : branches.get(i)) {
                    kids.add(n.describe(bp + "/" + n.name()));
                }
            }
            return new StepDescriptor(path, name, kindLabel(), false, null, kids);
        }
    }

    static final class ForEachParallelNode<I, A, B> implements Node<I> {
        final String name;
        final Workflow.RunStep<I, List<A>> itemsFn;
        final Class<A> itemType;
        final @Nullable String itemQualifier;
        final Workflow.@Nullable Key<List<B>> resultKey;
        final Workflow.@Nullable RunStep<I, B> itemOutputFn;
        final int maxConcurrency;
        final List<Node<I>> bodyNodes;

        ForEachParallelNode(
            String name,
            Workflow.RunStep<I, List<A>> itemsFn,
            Class<A> itemType,
            @Nullable String itemQualifier,
            Workflow.@Nullable Key<List<B>> resultKey,
            Workflow.@Nullable RunStep<I, B> itemOutputFn,
            int maxConcurrency,
            List<Node<I>> bodyNodes
        ) {
            this.name = name;
            this.itemsFn = itemsFn;
            this.itemType = itemType;
            this.itemQualifier = itemQualifier;
            this.resultKey = resultKey;
            this.itemOutputFn = itemOutputFn;
            this.maxConcurrency = maxConcurrency;
            this.bodyNodes = List.copyOf(bodyNodes);
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "FOR_EACH_PARALLEL"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return null; }

        @Override
        public StepDescriptor describe(String path) {
            List<StepDescriptor> kids = new java.util.ArrayList<>();
            for (Node<I> n : bodyNodes) {
                kids.add(n.describe(path + "[*]/" + n.name()));
            }
            return new StepDescriptor(path, name, kindLabel(), false, null, kids);
        }
    }

    static final class ChildNode<I, CI, CO> implements Node<I> {
        final String name;
        final WorkflowDescriptor<CI, CO> childDescriptor;
        final Workflow.RunStep<I, CI> inputFn;
        final ChildOptions childOptions;
        final boolean awaitImmediately;
        final @Nullable OutputSlot outputSlot;
        @Nullable CompensationSpec<I> compensation;

        ChildNode(
            String name,
            WorkflowDescriptor<CI, CO> childDescriptor,
            Workflow.RunStep<I, CI> inputFn,
            ChildOptions childOptions,
            boolean awaitImmediately,
            @Nullable OutputSlot outputSlot
        ) {
            this.name = name;
            this.childDescriptor = Objects.requireNonNull(childDescriptor, "childDescriptor");
            this.inputFn = inputFn;
            this.childOptions = childOptions;
            this.awaitImmediately = awaitImmediately;
            this.outputSlot = outputSlot;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return awaitImmediately ? "CHILD" : "START_CHILD"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return compensation; }
    }

    static final class AwaitChildNode<I> implements Node<I> {
        final String name;
        final String startChildStepName;
        final @Nullable OutputSlot outputSlot;

        AwaitChildNode(String name, String startChildStepName, @Nullable OutputSlot outputSlot) {
            this.name = name;
            this.startChildStepName = startChildStepName;
            this.outputSlot = outputSlot;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "AWAIT_CHILD"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return null; }
    }

    static final class PushTaskNode<I> implements Node<I> {
        final String name;
        final Workflow.RunStep<I, TaskDraft<?>> draftFn;

        PushTaskNode(String name, Workflow.RunStep<I, TaskDraft<?>> draftFn) {
            this.name = name;
            this.draftFn = draftFn;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "PUSH"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return null; }
    }

    static final class PublishStateNode<I> implements Node<I> {
        final String name;
        final @Nullable Class<?> clearType;
        final Workflow.@Nullable RunStep<I, Object> valueFn;

        PublishStateNode(String name, @Nullable Class<?> clearType,
                         Workflow.@Nullable RunStep<I, Object> valueFn) {
            this.name = name;
            this.clearType = clearType;
            this.valueFn = valueFn;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return clearType != null ? "CLEAR_STATE" : "PUBLISH"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return null; }
    }

    static final class ContinueAsNewNode<I> implements Node<I> {
        final String name;
        final Workflow.RunStep<I, Object> nextInputFn;

        ContinueAsNewNode(String name, Workflow.RunStep<I, Object> nextInputFn) {
            this.name = name;
            this.nextInputFn = nextInputFn;
        }

        @Override public String name() { return name; }
        @Override public String kindLabel() { return "CONTINUE_AS_NEW"; }
        @Override public boolean isBatch() { return false; }
        @Override public @Nullable CompensationSpec<I> compensation() { return null; }
    }
}
