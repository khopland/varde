package io.github.khopland.varde.junit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.ReproBundle;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.SpecResolver;
import java.time.Instant;
import java.time.InstantSource;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Replays a production task {@link ReproBundle} locally in a JUnit test—either directly against a
 * {@link TaskHandler} with zero database (on the JUnit thread, ready for IntelliJ breakpoints) or inside
 * embedded Postgres via {@link VardeTester} with the database clock set to {@link ReproBundle#dbClock()}.
 *
 * <pre>{@code
 * var bundle = ReproBundle.fromResource("repro/orders-4711.varde-repro.json");
 * var outcome = VardeRepro.replay(bundle)
 *     .codecs(codecs)
 *     .handle(Order.class, new OrdersHandler(repo));
 * }</pre>
 */
public final class VardeRepro {

    private VardeRepro() {}

    /** Starts a replay builder for a {@link ReproBundle.Kind#TASK} bundle. */
    public static TaskReplay replay(ReproBundle bundle) {
        Objects.requireNonNull(bundle, "bundle");
        if (bundle.kind() != ReproBundle.Kind.TASK || bundle.task() == null) {
            throw new IllegalArgumentException(
                "Expected a TASK repro bundle, got " + bundle.kind() + " (use WorkflowRepro for workflow bundles)");
        }
        return new TaskReplay(bundle, bundle.task());
    }

    /** Result of executing a {@link TaskHandler} directly against a replayed {@link TestTask}. */
    public record ReplayOutcome<T>(TestTask<T> task, @Nullable Decision decision, @Nullable Throwable thrown) {
        public boolean threw() {
            return thrown != null;
        }
    }

    /** Fluent builder for replaying a captured production task. */
    public static final class TaskReplay {

        private final ReproBundle bundle;
        private final ReproBundle.TaskData task;
        private PayloadCodecs codecs = PayloadCodecs.builtIn();
        private final Map<Class<?>, Object> contexts = new HashMap<>();
        private final Map<String, String> headerOverrides = new LinkedHashMap<>();
        private @Nullable InstantSource clockOverride;
        private boolean freezeClock = true;
        private boolean payloadOverridden;
        private @Nullable String payloadContentTypeOverride;
        private byte @Nullable [] payloadBytesOverride;

        private TaskReplay(ReproBundle bundle, ReproBundle.TaskData task) {
            this.bundle = bundle;
            this.task = task;
        }

        /**
         * Sets the {@link PayloadCodecs} used to decode the captured payload bytes. If the topic has
         * {@link io.github.khopland.varde.PayloadUpcasters}, give this {@code upcasters.applyTo(codecs)}.
         */
        public TaskReplay codecs(PayloadCodecs codecs) {
            this.codecs = Objects.requireNonNull(codecs, "codecs");
            return this;
        }

        /** Binds a batch context instance retrievable via {@link io.github.khopland.varde.Task#context(Class)}. */
        public <C> TaskReplay withContext(Class<? super C> type, C context) {
            contexts.put(Objects.requireNonNull(type, "type"), Objects.requireNonNull(context, "context"));
            return this;
        }

        /** Overrides the frozen clock (defaults to {@link InstantSource#fixed(Instant)} at {@link ReproBundle#dbClock()}). */
        public TaskReplay withClock(InstantSource clock) {
            this.clockOverride = Objects.requireNonNull(clock, "clock");
            return this;
        }

        /** Controls whether {@link #on(VardeTester)} shifts the simulated DB clock to {@link ReproBundle#dbClock()}. */
        public TaskReplay freezeClock(boolean freezeClock) {
            this.freezeClock = freezeClock;
            return this;
        }

        /** Adds or replaces a task header for this replay. */
        public TaskReplay withHeader(String key, String value) {
            headerOverrides.put(Objects.requireNonNull(key, "key"), Objects.requireNonNull(value, "value"));
            return this;
        }

        /** Replaces the captured payload bytes while preserving the original content type. */
        public TaskReplay withPayloadOverride(byte @Nullable [] bytes) {
            return withPayloadOverride(
                task.payload() == null ? "json" : task.payload().contentType(), bytes);
        }

        /** Replaces the captured payload bytes and content type. */
        public TaskReplay withPayloadOverride(String contentType, byte @Nullable [] bytes) {
            this.payloadOverridden = true;
            this.payloadContentTypeOverride = Objects.requireNonNull(contentType, "contentType");
            this.payloadBytesOverride = bytes;
            return this;
        }

        /** Builds a {@link TestTask} populated with the bundle's payload, headers, lineage, cursor, and frozen clock. */
        public <T> TestTask<T> toTestTask(Class<T> payloadType) {
            return toTestTask(TypeRef.of(Objects.requireNonNull(payloadType, "payloadType")));
        }

        /** Builds a {@link TestTask} for a topic spec's payload type. */
        public <T> TestTask<T> toTestTask(Class<? extends TopicSpec<T>> topic, PayloadCodecs codecs) {
            this.codecs = Objects.requireNonNull(codecs, "codecs");
            return toTestTask(SpecResolver.resolveTopic(Objects.requireNonNull(topic, "topic")).payloadType());
        }

        /** Builds a {@link TestTask} decoding the payload with the codec resolved for {@code payloadType}. */
        @SuppressWarnings("unchecked")
        public <T> TestTask<T> toTestTask(TypeRef<T> payloadType) {
            Objects.requireNonNull(payloadType, "payloadType");
            PayloadCodec<?> codec = codecs.codecFor(task.topic(), payloadType);
            if (codec == null) {
                codec = PayloadCodecs.builtIn().codecFor(payloadType);
            }
            if (codec == null) {
                throw new IllegalStateException("No PayloadCodec registered for " + payloadType.type());
            }
            return toTestTask((PayloadCodec<T>) codec);
        }

        private String payloadContentType(PayloadCodec<?> codec) {
            if (payloadOverridden && payloadContentTypeOverride != null) {
                return payloadContentTypeOverride;
            }
            return task.payload() == null ? codec.contentType() : task.payload().contentType();
        }

        /** Builds a {@link TestTask} decoding the payload with the given {@link PayloadCodec}. */
        public <T> TestTask<T> toTestTask(PayloadCodec<T> codec) {
            Objects.requireNonNull(codec, "codec");
            byte[] rawBytes = resolvePayloadBytes();
            T decoded = rawBytes == null ? null : codec.decode(rawBytes, payloadContentType(codec));
            Map<String, String> mergedHeaders = mergedHeaders();
            InstantSource clock = clockOverride != null ? clockOverride : InstantSource.fixed(bundle.dbClock());

            TestTask<T> testTask = TestTask.of(task.identifier(), decoded)
                .withId(task.taskId())
                .withTopic(task.topic())
                .withHeaders(mergedHeaders)
                .withFailures(task.failures())
                .withCreatedAt(task.createdAt())
                .withLineage(task.parentId(), task.rootId())
                .withBatchId(task.batchId())
                .withDeadline(task.expiresAt() != null ? task.expiresAt() : clock.instant())
                .withClock(clock);

            Map<String, String> meta = task.systemMeta();
            String revivedFrom = meta.get("revived_from");
            if (revivedFrom != null) {
                testTask = testTask.withRevivedFrom(Long.parseLong(revivedFrom));
            }
            String cursor = meta.get("cursor");
            if (cursor != null) {
                testTask = testTask.withCursor(cursor);
            }
            String scheduledFor = meta.get("scheduled_for");
            if (scheduledFor != null) {
                testTask = testTask.withScheduledFor(Instant.parse(scheduledFor));
            }
            for (Map.Entry<Class<?>, Object> ctx : contexts.entrySet()) {
                testTask = applyContext(testTask, ctx.getKey(), ctx.getValue());
            }
            return testTask;
        }

        /** Runs {@code handler} synchronously on the calling thread with zero database (ideal for IDE debugging). */
        public <T> ReplayOutcome<T> handle(Class<T> payloadType, TaskHandler<T> handler) {
            return handle(toTestTask(payloadType), handler);
        }

        /** Runs {@code handler} synchronously using the given {@link PayloadCodec}. */
        public <T> ReplayOutcome<T> handle(PayloadCodec<T> codec, TaskHandler<T> handler) {
            return handle(toTestTask(codec), handler);
        }

        private <T> ReplayOutcome<T> handle(TestTask<T> testTask, TaskHandler<T> handler) {
            Objects.requireNonNull(handler, "handler");
            try {
                Decision decision = handler.handle(testTask);
                return new ReplayOutcome<>(testTask, decision, null);
            } catch (Throwable t) {
                return new ReplayOutcome<>(testTask, null, t);
            }
        }

        /**
         * Pushes the captured task into embedded Postgres via {@code tester}, moves the simulated DB clock to
         * {@link ReproBundle#dbClock()} (when {@link #freezeClock(boolean)} is true), executes one batch on its topic,
         * and returns the resulting {@link VardeAdmin.TaskSummary}.
         */
        public VardeAdmin.TaskSummary on(VardeTester tester) {
            Objects.requireNonNull(tester, "tester");
            if (freezeClock) {
                try {
                    tester.setClock(bundle.dbClock());
                } catch (IllegalStateException ignored) {
                    // Tester has no movable clock attached; proceed with current clock
                }
            }
            String contentType = payloadOverridden
                ? Objects.requireNonNull(payloadContentTypeOverride)
                : (task.payload() == null ? "bin" : task.payload().contentType());
            byte[] bytes = resolvePayloadBytes();
            List<Long> ids = tester.admin().topic(task.topic()).pushRaw(List.of(new VardeAdmin.ManualTask(
                task.identifier(), contentType, bytes, mergedHeaders(), Insertion.APPEND, null, false, null
            )));
            long newTaskId = ids.getFirst();
            tester.step(task.topic());
            return tester.admin().find(newTaskId)
                .orElseThrow(() -> new IllegalStateException("Replayed task " + newTaskId + " not found after step"));
        }

        private byte @Nullable [] resolvePayloadBytes() {
            if (payloadOverridden) {
                return payloadBytesOverride;
            }
            if (task.payload() == null) {
                return null;
            }
            if (task.payload().redacted()) {
                throw new IllegalStateException(
                    "The task payload was redacted during export (binary payload); supply one with withPayloadOverride(...)");
            }
            return task.payload().toBytes();
        }

        private Map<String, String> mergedHeaders() {
            Map<String, String> merged = new LinkedHashMap<>(task.headers());
            merged.putAll(headerOverrides);
            return merged;
        }

        @SuppressWarnings("unchecked")
        private static <T, C> TestTask<T> applyContext(TestTask<T> task, Class<?> type, Object value) {
            return task.withContext((Class<C>) type, (C) value);
        }
    }
}
