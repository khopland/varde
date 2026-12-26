package io.github.khopland.varde.workflow;

import io.github.khopland.varde.engine.EngineTestHooks;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.RunStore.Found;
import io.github.khopland.varde.workflow.Values.Stored;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** What runs workflows on a node that has started. */
final class Engine implements Backend {

    private static final Logger log = LoggerFactory.getLogger(Engine.class);
    private static final Duration FIRST_PRUNE = Duration.ofMinutes(1);
    private static final int PRUNE_AT_ONCE = 1_000;

    final RunStore store;
    final RunWatcher watcher;
    /** Runs that a test wants to start over after each step. */
    final Set<String> crashing = ConcurrentHashMap.newKeySet();
    /** What a test follows the steps with. */
    final AtomicReference<@Nullable StepWatch> watch = new AtomicReference<>();
    private final Map<String, WorkflowDefinition<?, ?>> definitions;
    private final Values values;
    private final WorkflowObserver observer;
    private final InstantSource clock;
    private final Duration pruneInterval;
    private final AtomicReference<Instant> nextPrune;

    Engine(ExtensionContext context, Map<String, WorkflowDefinition<?, ?>> definitions, Map<String, Class<?>> aliases,
           WorkflowObserver observer, Duration pruneInterval) {
        this.store = new RunStore(context);
        this.watcher = new RunWatcher(store);
        this.definitions = definitions;
        this.values = new Values(aliases, context.codecs());
        this.observer = observer;
        this.clock = context.clock();
        this.pruneInterval = pruneInterval;
        this.nextPrune = new AtomicReference<>(now().plus(FIRST_PRUNE));
    }

    @Nullable WorkflowDefinition<?, ?> definition(String workflow) {
        return definitions.get(workflow);
    }

    /** The workflow that is registered with this name, if it returns {@code outputType}. */
    @SuppressWarnings("unchecked")
    <O> WorkflowDescriptor<Object, O> descriptor(String workflow, Class<O> outputType) {
        WorkflowDefinition<?, ?> definition = definitions.get(workflow);
        if (definition == null) {
            throw new IllegalArgumentException("Workflow '" + workflow + "' is not registered");
        }
        Class<?> returned = Values.rawClass(definition.descriptor().outputType().type());
        Checks.that(outputType.isAssignableFrom(returned), "Workflow '" + workflow + "' returns a " + returned.getName()
            + ", not a " + outputType.getName());
        return (WorkflowDescriptor<Object, O>) definition.descriptor();
    }

    Duration retention(String workflow) {
        WorkflowDefinition<?, ?> definition = definitions.get(workflow);
        return (definition == null ? WorkflowOptions.defaults() : definition.options()).retention();
    }

    int prune() {
        return store.prune(now(), PRUNE_AT_ONCE);
    }

    /** Deletes some expired runs. While there are more, the next messages go on with it, so that none has to wait long. */
    void pruneIfDue() {
        Instant now = now();
        Instant due = nextPrune.get();
        if (!now.isBefore(due) && nextPrune.compareAndSet(due, now.plus(pruneInterval))) {
            try {
                if (prune() == PRUNE_AT_ONCE) {
                    nextPrune.set(now);
                }
            } catch (RuntimeException e) {
                log.debug("Could not delete expired workflow runs", e);
            }
        }
    }

    @Override
    public Instant now() {
        return clock.instant();
    }

    @Override
    public Values values() {
        return values;
    }

    @Override
    public Map<String, String> inheritedHeaders(@Nullable RunRow parent) {
        return store.inheritedHeaders(parent);
    }

    @Override
    public <R extends @Nullable Object, X extends Throwable> R withHeaders(
        Map<String, String> headers, ScopedValue.CallableOp<R, X> code
    ) throws X {
        return store.withHeaders(headers, code);
    }

    @Override
    public WorkflowObserver observer() {
        return observer;
    }

    @Override
    public WorkflowOptions options(String workflow) {
        WorkflowDefinition<?, ?> definition = definitions.get(workflow);
        if (definition == null) {
            throw new IllegalArgumentException("Workflow '" + workflow + "' is not registered");
        }
        return definition.options();
    }

    @Override
    public void save(Save save) {
        EngineTestHooks.checkAlive();
        store.save(save);
    }

    @Override
    public <R extends @Nullable Object> R transact(SqlCode<R> code) throws Exception {
        EngineTestHooks.checkAlive();
        return store.transact(code);
    }

    @Override
    public @Nullable UUID holder(String workflow, String key) {
        Found holder = store.holder(workflow, key, now());
        return holder == null ? null : holder.info().id();
    }

    @Override
    public @Nullable Entry result(UUID run) {
        Found found = store.find(run);
        RunOutcome<Stored> outcome = found == null ? null : RunOutcome.of(found.info().status(), found.output(),
            found.info().error(), found.info().cancelReason());
        return outcome == null ? null : Activation.result(run, outcome, now());
    }

    @Override
    public List<Message> cancelChildren(RunRow run) {
        return store.cancelChildren(run);
    }

    @Override
    public boolean crashes(RunRow run) {
        return !crashing.isEmpty() && crashing.contains(run.workflow + "/" + run.key);
    }

    @Override
    public void beforeStep(RunRow run, String path) {
        StepWatch watching = watch.get();
        if (watching != null) {
            watching.before(run, path);
        }
    }

    @Override
    public void reached(String place, String step) {
        EngineTestHooks.reached(place, step);
    }

    @Override
    public void finished(RunRow run) {
        watcher.finished(run.id);
    }
}
