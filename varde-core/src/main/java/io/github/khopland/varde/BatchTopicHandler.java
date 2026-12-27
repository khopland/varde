package io.github.khopland.varde;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Class-based handler SPI for a batch-processing Varde topic (for Spring {@code @Component} beans or reusable handler classes).
 *
 * <p>For inline lambda registration, use {@link Varde.Builder#batchTopic(TopicRef, BatchHandler)} directly.
 *
 * @param <T> payload type
 */
public interface BatchTopicHandler<T> {

    /** The topic this handler processes. */
    TopicRef<T> topic();

    /** Handles a claimed batch of tasks together. */
    Map<Long, Decision> handle(List<Task<T>> batch) throws Exception;

    /**
     * Converts this handler to a {@link BatchHandler} once at registration time.
     * Sub-interfaces (such as {@code PipelineHandler}) may override this to materialize their handler once.
     */
    default BatchHandler<T> asBatchHandler() {
        return this::handle;
    }

    /** Optional hook to customize this topic's {@link TopicOptions} starting from engine defaults. */
    default void configure(TopicOptions.Builder options) {}

    /** Binds {@code handler} to {@code topic} with default {@link TopicOptions}. */
    static <T> BatchTopicHandler<T> of(TopicRef<T> topic, BatchHandler<T> handler) {
        return of(topic, _ -> {}, handler);
    }

    /** Binds {@code handler} to {@code topic} with customized {@link TopicOptions}. */
    static <T> BatchTopicHandler<T> of(
        TopicRef<T> topic,
        Consumer<TopicOptions.Builder> options,
        BatchHandler<T> handler
    ) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(handler, "handler");
        return new BatchTopicHandler<>() {
            @Override
            public TopicRef<T> topic() {
                return topic;
            }

            @Override
            public void configure(TopicOptions.Builder builder) {
                options.accept(builder);
            }

            @Override
            public Map<Long, Decision> handle(List<Task<T>> batch) throws Exception {
                return handler.handle(batch);
            }

            @Override
            public BatchHandler<T> asBatchHandler() {
                return handler;
            }
        };
    }
}
