package io.github.khopland.varde.extension;

import java.util.Map;

import io.github.khopland.varde.TopicOptions;

import org.jspecify.annotations.Nullable;

/**
 * Topic-scoped JVM extension hook for {@link io.github.khopland.varde.Varde}.
 *
 * <p>Extensions are resolved once per worker topic during {@link io.github.khopland.varde.Varde#start()},
 * so topics that do not match {@link #appliesTo(String, TopicOptions)} (or return {@code null} hooks)
 * incur zero runtime overhead and keep the {@code complete_and_claim} fast path intact.
 *
 * <p>Registration order matters:
 * <ul>
 *   <li>{@link #onStart(ExtensionContext)} runs in registration order; {@link #onClose()} runs in
 *       reverse order after in-flight workers have drained.</li>
 *   <li>{@link ClaimGate}s run in registration order; earlier gates narrow {@code maxTasks} for
 *       later gates and are unwound via {@link ClaimGate#afterClaim(int, int)} in reverse order.</li>
 *   <li>{@link TaskInterceptor}s and {@link BatchInterceptor}s wrap handlers with the first
 *       registered extension outermost.</li>
 * </ul>
 */
public interface TopicExtension {

    /** Human-readable name used in logs and {@link io.github.khopland.varde.VardeHealth#extensionDiagnostics()}. */
    String name();

    /**
     * Returns whether this extension applies to the given worker topic. Evaluated once at startup.
     */
    default boolean appliesTo(String topic, TopicOptions options) {
        return true;
    }

    /**
     * Lifecycle hook invoked during {@link io.github.khopland.varde.Varde#start()}, after schema
     * migration and topic/node registration and before topic workers start claiming. It runs on every
     * node, including push-only ones ({@code processingEnabled=false}), where
     * {@link ExtensionContext#workerTopics()} is empty and {@link ExtensionContext#nodeId()} is {@code 0};
     * {@link #onClose()} follows on {@link io.github.khopland.varde.Varde#close()} either way.
     */
    default void onStart(ExtensionContext context) {}

    /**
     * Returns an optional pre-claim gate for {@code topic}, or {@code null} if this extension does
     * not gate claiming on this topic.
     */
    default @Nullable ClaimGate claimGate(String topic, TopicOptions options) {
        return null;
    }

    /**
     * Returns an optional around-interceptor for a single-task ({@link io.github.khopland.varde.TaskHandler})
     * topic, or {@code null} if none applies.
     */
    default @Nullable TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
        return null;
    }

    /**
     * Returns an optional around-interceptor for a batch ({@link io.github.khopland.varde.BatchHandler})
     * topic, or {@code null} if none applies.
     */
    default @Nullable BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
        return null;
    }

    /**
     * Returns an optional interceptor for drafts pushed to {@code topic}, or {@code null} if none applies.
     *
     * <p>Unlike the other hooks, this is resolved for every topic this node pushes to, including topics it
     * does not process, the first time it pushes there (then cached), and {@link #appliesTo} is not
     * consulted. {@code options} is the topic's registered options, or null when this node did not
     * register the topic.
     */
    default @Nullable PushInterceptor pushInterceptor(String topic, @Nullable TopicOptions options) {
        return null;
    }

    /**
     * Optional informational diagnostics surfaced in {@link io.github.khopland.varde.VardeHealth#extensionDiagnostics()}
     * (e.g. {@code Map.of("payments", "OPEN (retry in 14s)")}). Diagnostics are purely informational
     * and never change {@link io.github.khopland.varde.VardeHealth.Status}.
     */
    default Map<String, String> diagnostics() {
        return Map.of();
    }

    /**
     * Lifecycle hook invoked when a topic is mounted at runtime on an already-started
     * {@link io.github.khopland.varde.Varde} engine. Runs in registration order after the topic row
     * is persisted and (when {@link TopicRuntime#hasWorker()} is true) before its worker threads
     * begin claiming.
     */
    default void onTopicMounted(TopicRuntime topic) {}

    /**
     * Lifecycle hook invoked when a topic is unmounted at runtime from a running
     * {@link io.github.khopland.varde.Varde} engine. Runs in reverse registration order after the
     * topic's worker threads have drained and stopped.
     */
    default void onTopicUnmounted(TopicRuntime topic) {}

    /**
     * Lifecycle hook invoked during {@link io.github.khopland.varde.Varde#close()} after workers
     * have drained in-flight tasks.
     */
    default void onClose() {}
}
