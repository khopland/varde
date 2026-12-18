package io.github.khopland.varde;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Handler SPI for a batch-processing Varde topic.
 *
 * <p>Implement {@link #handle(List)} on a class (for example a Spring {@code @Component}), or bind
 * a {@link TopicSpec} inline with {@link #forTopic(Class)}. Override
 * {@link #configure(TopicOptions.Builder)} only when customizing options in code.
 *
 * @param <T> payload type
 */
@FunctionalInterface
public interface BatchTopicHandler<T> extends TopicSpec<T> {

    Map<Long, Decision> handle(List<Task<T>> batch) throws Exception;

    /**
     * Optional hook to customize this topic's {@link TopicOptions} starting from engine defaults.
     */
    default void configure(TopicOptions.Builder options) {}

    /**
     * Starts a fluent builder that configures {@link TopicOptions} and a batch handler for
     * {@code topic}, returning a {@link BatchTopicHandler} ready for {@link Varde.Builder#handler}
     * or Spring {@code @Bean} auto-discovery.
     */
    static <T> Builder<T> forTopic(Class<? extends TopicSpec<T>> topic) {
        Objects.requireNonNull(topic, "topic");
        SpecResolver.resolveTopic(topic);
        return new Builder<>(topic);
    }

    /**
     * Binds {@code handler} to {@code topic} with default {@link TopicOptions}.
     */
    static <T> BatchTopicHandler<T> forTopic(Class<? extends TopicSpec<T>> topic, BatchHandler<T> handler) {
        return forTopic(topic).handle(handler);
    }

    /** Fluent builder returned by {@link #forTopic(Class)}. */
    final class Builder<T> {
        private final Class<? extends TopicSpec<T>> topic;
        private Consumer<TopicOptions.Builder> optionsConfigurer = _ -> {};

        private Builder(Class<? extends TopicSpec<T>> topic) {
            this.topic = topic;
        }

        /** Customizes this topic's {@link TopicOptions} starting from engine defaults. */
        public Builder<T> configure(Consumer<TopicOptions.Builder> configurer) {
            Objects.requireNonNull(configurer, "configurer");
            Consumer<TopicOptions.Builder> prev = this.optionsConfigurer;
            this.optionsConfigurer = b -> {
                prev.accept(b);
                configurer.accept(b);
            };
            return this;
        }

        /** Builds a {@link BatchTopicHandler} bound to the configured {@link TopicSpec}. */
        public BatchTopicHandler<T> handle(BatchHandler<T> handler) {
            Objects.requireNonNull(handler, "handler");
            Class<? extends TopicSpec<T>> boundTopic = this.topic;
            Consumer<TopicOptions.Builder> configurer = this.optionsConfigurer;
            return new BatchTopicHandler<>() {
                @Override
                public Class<? extends TopicSpec<T>> topicSpec() {
                    return boundTopic;
                }

                @Override
                public void configure(TopicOptions.Builder options) {
                    configurer.accept(options);
                }

                @Override
                public Map<Long, Decision> handle(List<Task<T>> batch) throws Exception {
                    return handler.handle(batch);
                }
            };
        }
    }
}
