package io.github.khopland.varde;

import java.util.Objects;
import java.util.function.Consumer;

/**
 * Class-based handler SPI for a single-task Varde topic (for Spring {@code @Component} beans or reusable handler classes).
 *
 * <p>For inline lambda registration, use {@link Varde.Builder#topic(TopicRef, TaskHandler)} directly.
 *
 * @param <T> payload type
 */
public interface TopicHandler<T> {

    /** The topic this handler processes. */
    TopicRef<T> topic();

    /** Handles a single claimed task on a virtual thread (holding no DB connection). */
    Decision handle(Task<T> task) throws Exception;

    /**
     * Optional hook to customize this topic's {@link TopicOptions} starting from engine defaults.
     * External overrides (such as Spring Boot {@code varde.topics.<name>.*}) apply afterwards.
     */
    default void configure(TopicOptions.Builder options) {}

    /** Binds {@code handler} to {@code topic} with default {@link TopicOptions}. */
    static <T> TopicHandler<T> of(TopicRef<T> topic, TaskHandler<T> handler) {
        return of(topic, _ -> {}, handler);
    }

    /** Binds {@code handler} to {@code topic} with customized {@link TopicOptions}. */
    static <T> TopicHandler<T> of(
        TopicRef<T> topic,
        Consumer<TopicOptions.Builder> options,
        TaskHandler<T> handler
    ) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(handler, "handler");
        return new TopicHandler<>() {
            @Override
            public TopicRef<T> topic() {
                return topic;
            }

            @Override
            public void configure(TopicOptions.Builder builder) {
                options.accept(builder);
            }

            @Override
            public Decision handle(Task<T> task) throws Exception {
                return handler.handle(task);
            }
        };
    }
}
