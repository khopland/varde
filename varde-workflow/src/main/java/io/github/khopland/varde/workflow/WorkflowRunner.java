package io.github.khopland.varde.workflow;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.Values.Stored;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Runs a workflow in memory, without a database, for unit tests. Time passes at once, a failed step is not retried, and
 * steps that need a connection are not possible: use {@link WorkflowTester} for those.
 */
@Experimental
public final class WorkflowRunner<I, O> {

    private static final int MOST = 10_000;

    private final WorkflowDefinition<I, O> definition;
    private final Map<String, Function<@Nullable Object, @Nullable Object>> children = new HashMap<>();
    private final List<Entry> signals = new ArrayList<>();
    private final List<TaskDraft<?>> pushed = new ArrayList<>();
    private final Map<String, String> headers = new HashMap<>();
    private final Map<String, Object> states = new HashMap<>();
    private final Map<String, Class<?>> aliases = new HashMap<>();
    private Instant clock = Instant.parse("2026-01-01T00:00:00Z");

    WorkflowRunner(WorkflowHandler<I, O> handler) {
        this.definition = WorkflowDefinition.of(handler, _ -> {}, Map.of());
    }

    /** Sets the time at which the runs start. */
    public WorkflowRunner<I, O> clock(Instant initialTime) {
        clock = initialTime;
        return this;
    }

    /** Gives a header to each run. */
    public <V> WorkflowRunner<I, O> withHeader(HeaderKey<V> key, V value) {
        headers.put(key.name(), key.encode(value));
        return this;
    }

    /** Gives a signal to each run. */
    public WorkflowRunner<I, O> withSignal(Object payload) {
        return withSignal(WorkflowOperations.typeOf(payload), payload);
    }

    public <S> WorkflowRunner<I, O> withSignal(Class<S> signalType, @Nullable S payload) {
        signals.add(new Entry(Journal.signalPath(signals.size() + 1), EventKind.SIGNAL, StepStatus.OK, clock, 0,
            SpecResolver.resolveName(signalType), Values.live().encodeExactly("signal", payload, signalType), null));
        return this;
    }

    /** Calls {@code child} instead of starting a child run. */
    @SuppressWarnings("unchecked")
    public <CI, CO> WorkflowRunner<I, O> withChild(
        Class<? extends WorkflowSpec<CI, CO>> childSpec, Function<@Nullable CI, @Nullable CO> child
    ) {
        children.put(WorkflowDescriptor.nameOf(childSpec), input -> child.apply((CI) input));
        return this;
    }

    /** Reads values recorded as {@code recordedName} as {@code type} in a {@link #replay}: the class has been renamed or moved. */
    public WorkflowRunner<I, O> typeAlias(String recordedName, Class<?> type) {
        aliases.put(Checks.notBlank(recordedName, "recordedName"), Objects.requireNonNull(type, "type"));
        return this;
    }

    /**
     * Goes through the journal of a run that another version of the code has left, with this code, and says whether this
     * code fits it. It executes no step. {@code codecs} are those of the application, which wrote the values.
     */
    public ReplayResult replay(RunSnapshot snapshot, PayloadCodecs codecs) {
        return Replay.of(definition, new Values(Map.copyOf(aliases), Objects.requireNonNull(codecs, "codecs")), snapshot);
    }

    public List<TaskDraft<?>> pushedTasks() {
        return List.copyOf(pushed);
    }

    /** What a run has published last of this type. */
    public <V> Optional<V> publishedState(Class<V> stateType) {
        return Optional.ofNullable(stateType.cast(states.get(SpecResolver.resolveName(stateType))));
    }

    public RunOutcome<O> run(String businessKey, @Nullable I input) {
        Map<String, @Nullable I> inputs = new HashMap<>();
        inputs.put(businessKey, input);
        return Objects.requireNonNull(runBatch(inputs).get(businessKey));
    }

    /** Runs several runs as one batch and returns their outcomes by business key. */
    public Map<String, RunOutcome<O>> runBatch(Map<String, @Nullable I> inputs) {
        Memory memory = new Memory();
        inputs.forEach((key, input) -> {
            RunRow run = new RunRow(RunStore.newId(clock), definition.name(), key, null, null, definition.options().version(),
                null, memory.values().encodeExactly("input", input, definition.descriptor().inputType().type()));
            run.headers = Map.copyOf(headers);
            signals.forEach(run.journal()::add);
            memory.runs.put(run.id, run);
            memory.messages.add(new Backend.Message(run.workflow, run.id, null));
        });
        memory.execute();
        Map<String, RunOutcome<O>> outcomes = new LinkedHashMap<>();
        memory.runs.values().forEach(run -> outcomes.put(run.key, outcome(run)));
        return outcomes;
    }

    @SuppressWarnings("unchecked")
    private RunOutcome<O> outcome(RunRow run) {
        RunOutcome<O> outcome = RunOutcome.of(run.status, run.output == null ? null : (O) run.output.live(), run.error, run.cancelReason);
        return outcome != null ? outcome : new RunOutcome.Failed<>(run.error != null ? run.error
            : new WorkflowError("MissingSignal", "The run waits for a signal; give it one with withSignal(...)", null));
    }

    private final class Memory implements Backend {
        private final Map<UUID, RunRow> runs = new LinkedHashMap<>();
        private final List<Message> messages = new ArrayList<>();
        private final Values values = Values.live();
        private @Nullable UnsupportedOperationException unsupported;

        /** Gives the runs their messages, one at a time as the queue does, until there are none left. */
        void execute() {
            for (int i = 0; i < MOST; i++) {
                Map<UUID, Message> next = next();
                if (next.isEmpty()) {
                    return;
                }
                Batch<I> batch = new Batch<>(next.size(), definition.options().stepConcurrency());
                try {
                    batch.execute("varde-workflow-runner",
                        next.values().stream().<Runnable>map(message -> () -> activate(batch, message)).toList());
                } catch (InterruptedException e) {
                    throw new IllegalStateException("Interrupted", e);
                }
                if (unsupported != null) {
                    throw unsupported;
                }
            }
            throw new IllegalStateException("The workflow did not end after " + MOST + " activations");
        }

        private void activate(Batch<I> batch, Message message) {
            RunRow run = Objects.requireNonNull(runs.get(message.run()));
            Decision decision = new Activation<>(definition, run, this, batch, Runnable::run)
                .run(0, () -> message.entry() == null ? List.of() : List.of(message.entry()));
            if (decision instanceof Decision.Retry(_, var delay, _)) {
                synchronized (this) {
                    messages.add(new Message(run.workflow, run.id, delay == null ? clock : clock.plus(delay), message.entry(), null));
                }
            }
        }

        /** The first message of each run that has one now, or at the earliest time that one has. */
        private Map<UUID, Message> next() {
            messages.removeIf(message -> !Objects.requireNonNull(runs.get(message.run())).status.isOpen());
            messages.stream().map(message -> Objects.requireNonNullElse(message.at(), clock)).min(Comparator.naturalOrder())
                .filter(clock::isBefore).ifPresent(time -> clock = time);
            Map<UUID, Message> next = new LinkedHashMap<>();
            messages.removeIf(message -> (message.at() == null || !message.at().isAfter(clock))
                && next.putIfAbsent(message.run(), message) == null);
            return next;
        }

        @Override
        public synchronized void save(Save save) {
            messages.addAll(save.messages().stream().filter(message -> runs.containsKey(message.run())).toList());
            pushed.addAll(save.pushes());
            save.children().forEach(child -> messages.add(new Message(save.run().workflow, save.run().id, call(child))));
            for (Entry state : save.run().journal().entries(Entry::isState)) {
                states.compute(Journal.stateOf(state), (_, _) -> state.value() == null ? null : state.value().live());
            }
        }

        private Entry call(NewRun child) {
            RunOutcome<Stored> outcome;
            try {
                Object result = Objects.requireNonNull(children.get(child.workflow())).apply(child.input().live());
                outcome = new RunOutcome.Completed<>(values.encodeExactly("result", result, Object.class));
            } catch (RuntimeException e) {
                outcome = new RunOutcome.Failed<>(WorkflowError.of(e));
            }
            return Activation.result(child.id(), outcome, clock);
        }

        @Override
        public Instant now() {
            return clock;
        }

        @Override
        public Values values() {
            return values;
        }

        @Override
        public WorkflowObserver observer() {
            return WorkflowObserver.NOOP;
        }

        @Override
        public WorkflowOptions options(String workflow) {
            Checks.that(children.containsKey(workflow), "Say what workflow '" + workflow + "' returns with withChild(...)");
            return WorkflowOptions.defaults();
        }

        @Override
        public boolean retries() {
            return false;
        }

        @Override
        public <R extends @Nullable Object> R transact(SqlCode<R> code) {
            unsupported = new UnsupportedOperationException(
                "transact steps need a database; test this workflow with WorkflowTester");
            throw unsupported;
        }

        @Override
        public @Nullable UUID holder(String workflow, String key) {
            return null;
        }

        @Override
        public @Nullable Entry result(UUID run) {
            return null;
        }

        @Override
        public List<Message> cancelChildren(RunRow run) {
            return List.of();
        }
    }
}
