package io.github.khopland.varde.workflow;

import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.engine.PropagatedHeaders;
import io.github.khopland.varde.workflow.Journal.Chunk;
import io.github.khopland.varde.workflow.Journal.Entry;
import io.github.khopland.varde.workflow.RunRow.Waiting;
import io.github.khopland.varde.workflow.Values.Stored;
import java.sql.Connection;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/** What activations need from outside: the database, or a {@link WorkflowRunner} that does without one. */
interface Backend {

    /** A run to insert. */
    record NewRun(UUID id, String workflow, String key, KeyUniqueness uniqueness, @Nullable UUID parent,
                  @Nullable String parentWorkflow, boolean cancelWithParent, int version, @Nullable Instant startsAt, Stored input,
                  Instant createdAt, Map<String, String> headers) {

        public NewRun {
            if (startsAt != null) {
                startsAt = startsAt.truncatedTo(ChronoUnit.MILLIS); // a message has no more, and must not come before it
            }
        }

        static NewRun of(Backend backend, WorkflowDescriptor<?, ?> workflow, String key, StartOptions start, @Nullable Object input,
                         @Nullable RunRow parent, boolean cancelWithParent) {
            String name = workflow.name();
            WorkflowOptions options = backend.options(name);
            Instant now = backend.now();
            return new NewRun(RunStore.newId(now), name, key, Objects.requireNonNullElse(start.keyUniqueness(), options.keyUniqueness()),
                parent == null ? null : parent.id, parent == null ? null : parent.workflow, cancelWithParent, options.version(),
                start.startsAt(now),
                backend.values().encodeExactly("input of workflow '" + name + "'", input, workflow.inputType().type()), now,
                PropagatedHeaders.over(backend.inheritedHeaders(parent), start.headers()));
        }

        /** What starts the run: a signal that it gets at once, or else a wake-up. */
        List<Message> firstMessages(@Nullable Entry signal) {
            List<Message> messages = new ArrayList<>();
            if (startsAt != null) {
                messages.add(Message.at(startsAt, workflow, id));
            }
            if (signal != null || startsAt == null) {
                messages.add(new Message(workflow, id, signal));
            }
            return messages;
        }
    }

    /** Tells a run that something has happened to it, now or at a later time. Without an entry, it only wakes the run. */
    record Message(String workflow, UUID run, @Nullable Instant at, @Nullable Entry entry, @Nullable String dedupKey) {

        private static final TypeRef<byte[]> BYTES = TypeRef.of(byte[].class);
        private static final int URGENT = 100;

        Message(String workflow, UUID run, @Nullable Entry entry) {
            this(workflow, run, null, entry, null);
        }

        static Message at(Instant time, String workflow, UUID run) {
            return new Message(workflow, run, time, new Entry("", EventKind.TIMER, StepStatus.OK, time, null), null);
        }

        static Message cancel(String workflow, UUID run, @Nullable String reason) {
            return new Message(workflow, run, new Entry(Journal.CANCEL, EventKind.STATE, StepStatus.OK, Instant.EPOCH,
                reason == null ? null : Stored.text(reason)));
        }

        TaskDraft<byte[]> draft() {
            TaskDraft.Builder<byte[]> draft = TaskDraft.builderInternal(WorkflowDefinition.topic(workflow), BYTES, run.toString())
                .payload(Journal.encode(entry == null ? List.of() : List.of(entry)));
            if (at != null) {
                draft.runAt(at);
            }
            if (entry != null && entry.path().equals(Journal.CANCEL)) {
                draft.priority(URGENT); // passes a message that waits to be retried
            }
            if (dedupKey != null) {
                draft.dedupKey(dedupKey);
            }
            return draft.build();
        }
    }

    /**
     * What to write for a run in one transaction. {@code received} are waiting messages that the run needs no more, as long as
     * it has the one that this node handles.
     */
    record Save(RunRow run, Chunk chunk, Instant at, @Nullable Instant expiresAt, @Nullable Stored newInput,
                List<NewRun> children, List<Message> messages, List<TaskDraft<?>> pushes, List<Waiting> received) {}

    @FunctionalInterface
    interface SqlCode<R extends @Nullable Object> {
        R run(Connection connection, Consumer<List<Save>> save) throws Exception;
    }

    Instant now();

    Values values();

    WorkflowObserver observer();

    /** The headers that a new run gets from the run that starts it, or if {@code parent} is null, from this thread. */
    default Map<String, String> inheritedHeaders(@Nullable RunRow parent) {
        return Map.of();
    }

    /** Runs code that may push and start things for a run with these headers. */
    default <R extends @Nullable Object, X extends Throwable> R withHeaders(
        Map<String, String> headers, ScopedValue.CallableOp<R, X> code
    ) throws X {
        return code.call();
    }

    /** The options of a workflow that this node knows. */
    WorkflowOptions options(String workflow);

    /** Writes it, unless someone else has changed the run since it was read: that is an error with {@link RunStore#FENCE_LOST}. */
    void save(Save save);

    /** Runs code in a transaction, which also saves what the code gives to its second argument. */
    <R extends @Nullable Object> R transact(SqlCode<R> code) throws Exception;

    /** The run that has a business key. Takes the key from one whose time with it is over. */
    @Nullable UUID holder(String workflow, String key);

    /** The result of a run, if it has finished. */
    @Nullable Entry result(UUID run);

    /** The open runs to cancel together with this one. */
    List<Message> cancelChildren(RunRow run);

    /** Whether a step that fails gets another try. */
    default boolean retries() {
        return true;
    }

    /** Whether a test wants the run to start over after each step. */
    default boolean crashes(RunRow run) {
        return false;
    }

    /** Before the code of a step. A test may throw something here that makes the step fail. */
    default void beforeStep(RunRow run, String path) {}

    /** The run has got to a place where a test may let the node die, by throwing. {@code %s} stands for the step. */
    default void reached(String place, String step) {}

    default void finished(RunRow run) {}
}
