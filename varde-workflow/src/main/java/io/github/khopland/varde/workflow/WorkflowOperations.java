package io.github.khopland.varde.workflow;

import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.workflow.Backend.Message;
import io.github.khopland.varde.workflow.Backend.NewRun;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.RunStore.Found;
import java.util.List;
import java.util.UUID;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** Starts, signals and cancels runs: in the open transaction of the caller, if there is one, or in one of its own. */
@Experimental
public abstract sealed class WorkflowOperations permits VardeWorkflows, VardeWorkflows.OnConnection {

    private static final int ATTEMPTS = 5;

    WorkflowOperations() {}

    abstract Engine engine();

    /** The store in the transaction that the caller wants to write in. */
    abstract RunStore store();

    /** Starts a run, or returns the one that has this business key; {@link RunHandle#created} tells which. */
    public final <I, O> RunHandle<O> start(
        Class<? extends WorkflowSpec<I, O>> workflow, String businessKey, @Nullable I input
    ) {
        return start(workflow, businessKey, input, StartOptions.defaults());
    }

    public final <I, O> RunHandle<O> start(
        Class<? extends WorkflowSpec<I, O>> workflow, String businessKey, @Nullable I input, StartOptions options
    ) {
        return start(WorkflowDescriptor.resolve(workflow), businessKey, input, options, null);
    }

    /**
     * Starts a run of the workflow that has this name, for one without a class of its own such as a
     * {@link Workflow#named} one. {@code outputType} is the class of what it returns, {@code Void.class} for nothing.
     */
    public final <O> RunHandle<O> start(String workflow, String businessKey, @Nullable Object input, Class<O> outputType) {
        return start(workflow, businessKey, input, outputType, StartOptions.defaults());
    }

    public final <O> RunHandle<O> start(
        String workflow, String businessKey, @Nullable Object input, Class<O> outputType, StartOptions options
    ) {
        WorkflowDescriptor<Object, O> descriptor = engine().descriptor(workflow, outputType);
        Class<?> inputType = Values.rawClass(descriptor.inputType().type());
        Checks.that(input == null || inputType.isInstance(input), "Workflow '" + workflow + "' takes a " + inputType.getName()
            + ", not a " + (input == null ? "null" : input.getClass().getName()));
        return start(descriptor, businessKey, input, options, null);
    }

    public final <I, O> RunHandle<O> startOrSignal(
        Class<? extends WorkflowSpec<I, O>> workflow, String businessKey, @Nullable I input, Object signal
    ) {
        return startOrSignal(workflow, businessKey, input, StartOptions.defaults(), typeOf(signal), signal, null);
    }

    /** Sends a signal to the run that has this business key, and starts it with the signal if there is none. */
    public final <I, O, S> RunHandle<O> startOrSignal(
        Class<? extends WorkflowSpec<I, O>> workflow, String businessKey, @Nullable I input, StartOptions options,
        Class<S> signalType, @Nullable S payload, @Nullable String dedupKey
    ) {
        Entry signal = signal(signalType, payload, dedupKey);
        RunHandle<O> run = start(WorkflowDescriptor.resolve(workflow), businessKey, input, options, signal);
        if (!run.created()) {
            deliver(run.id(), run.workflowName(), signal);
        }
        return run;
    }

    private <I, O> RunHandle<O> start(
        WorkflowDescriptor<I, O> workflow, String businessKey, @Nullable I input, StartOptions options, @Nullable Entry signal
    ) {
        Checks.notBlank(businessKey, "businessKey");
        NewRun run = NewRun.of(engine(), workflow, businessKey, options, input, null, false);
        String name = run.workflow();
        RunStore store = store();
        for (int i = 0; i < ATTEMPTS; i++) {
            if (store.insert(run, run.firstMessages(signal))) {
                return new RunHandle<>(this, run.id(), name, workflow.outputType(), businessKey, true);
            }
            Found holder = store.holder(name, businessKey, run.createdAt());
            if (holder != null) {
                return handle(holder, workflow.outputType());
            }
        }
        throw new IllegalStateException("Other runs of workflow '" + name + "' keep taking the business key '" + businessKey + "'");
    }

    final <O> RunHandle<O> handle(Found run, TypeRef<O> outputType) {
        return new RunHandle<>(this, run.info().id(), run.info().workflowName(), outputType, run.info().businessKey(), false);
    }

    public final SignalDelivery signal(UUID runId, Object payload) {
        return signal(runId, typeOf(payload), payload, null);
    }

    public final <S> SignalDelivery signal(UUID runId, Class<S> signalType, @Nullable S payload) {
        return signal(runId, signalType, payload, null);
    }

    /** Sends a signal to a run, unless it has one of this type with the same {@code dedupKey}. */
    public final <S> SignalDelivery signal(
        UUID runId, Class<S> signalType, @Nullable S payload, @Nullable String dedupKey
    ) {
        return deliver(store().find(runId), signal(signalType, payload, dedupKey));
    }

    public final <S> SignalDelivery signal(
        Class<? extends WorkflowSpec<?, ?>> workflow, String businessKey, Class<S> signalType, @Nullable S payload,
        @Nullable String dedupKey
    ) {
        return deliver(store().find(WorkflowDescriptor.nameOf(workflow), businessKey), signal(signalType, payload, dedupKey));
    }

    private SignalDelivery deliver(@Nullable Found run, Entry signal) {
        return run == null || run.info().status().isTerminal() ? delivery(run == null ? null : run.info().status(), false)
            : deliver(run.info().id(), run.info().workflowName(), signal);
    }

    /** Sends a signal to a run that need not be open. */
    final SignalDelivery deliver(UUID runId, String workflow, Entry signal) {
        RunStore store = store();
        String dedupKey = signal.ref();
        if (dedupKey == null) {
            Found run = store.send(new Message(workflow, runId, signal));
            return delivery(run == null ? null : run.info().status(), true);
        }
        List<RunRow> runs = store.load(List.of(runId));
        String name = String.valueOf(signal.name());
        return delivery(runs.isEmpty() ? null : runs.getFirst().status, runs.stream().anyMatch(run -> run.status.isOpen()
            && !run.journal().hasReceived(name, dedupKey)
            && store.sendOnce(new Message(workflow, runId, null, signal, runId + "/" + name + "/" + dedupKey))));
    }

    private static SignalDelivery delivery(@Nullable RunStatus run, boolean isNew) {
        return run == null ? SignalDelivery.NOT_FOUND : run.isTerminal() ? SignalDelivery.RUN_FINISHED
            : isNew ? SignalDelivery.DELIVERED : SignalDelivery.DUPLICATE;
    }

    final <S> Entry signal(Class<S> type, @Nullable S payload, @Nullable String dedupKey) {
        String name = SpecResolver.resolveName(type);
        return new Entry("", EventKind.SIGNAL, StepStatus.OK, engine().now(), 0, name,
            payload == null ? null : engine().values().encodeExactly("signal '" + name + "'", payload, type), dedupKey);
    }

    @SuppressWarnings("unchecked")
    static Class<Object> typeOf(Object signal) {
        return (Class<Object>) signal.getClass();
    }

    public final boolean cancel(UUID runId) {
        return cancel(runId, null);
    }

    /**
     * Asks a run to stop. When it has ended the step it is at, it undoes its steps and cancels its children. Returns false
     * if the run has finished or does not exist.
     */
    public final boolean cancel(UUID runId, @Nullable String reason) {
        return cancel(store().find(runId), reason);
    }

    public final boolean cancel(Class<? extends WorkflowSpec<?, ?>> workflow, String businessKey, @Nullable String reason) {
        return cancel(store().find(WorkflowDescriptor.nameOf(workflow), businessKey), reason);
    }

    private boolean cancel(@Nullable Found run, @Nullable String reason) {
        return run != null && run.info().status().isOpen()
            && store().send(Message.cancel(run.info().workflowName(), run.info().id(), reason)) != null;
    }
}
