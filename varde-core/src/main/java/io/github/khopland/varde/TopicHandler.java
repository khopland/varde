package io.github.khopland.varde;

import java.util.Objects;
import java.util.function.Consumer;

/**
 * Handler SPI for a single-task Varde topic.
 *
 * <p>Implement {@link #handle(Task)} on a class (for example a Spring {@code @Component}), or bind
 * a {@link TopicSpec} inline with {@link #forTopic(Class)}:
 *
 * {@snippet :
 * @Bean
 * TopicHandler<Order> ordersHandler(OrderService orders) {
 *     return TopicHandler.forTopic(OrdersTopic.class)
 *         .configure(opts -> opts.concurrency(8).batchSize(50))
 *         .handle(task -> orders.process(task.payload()));
 * }
 * }
 *
 * <p>Override {@link #configure(TopicOptions.Builder)} only when customizing per-topic options in
 * code; otherwise engine defaults and external configuration (such as Spring {@code varde.topics.*})
 * apply automatically.
 *
 * @param <T> payload type
 */
@FunctionalInterface
public interface TopicHandler<T> extends TopicSpec<T> {

    Decision handle(Task<T> task) throws Exception;

    /**
     * Optional hook to customize this topic's {@link TopicOptions} starting from engine defaults.
     * External overrides (such as Spring Boot {@code varde.topics.<name>.*}) apply afterwards.
     */
    default void configure(TopicOptions.Builder options) {}

    /**
     * Starts a fluent builder that configures {@link TopicOptions} and a single-task handler for
     * {@code topic}, returning a {@link TopicHandler} ready for {@link Varde.Builder#handler} or
     * Spring {@code @Bean} auto-discovery.
     */
    static <T> Builder<T> forTopic(Class<? extends TopicSpec<T>> topic) {
        Objects.requireNonNull(topic, "topic");
        SpecResolver.resolveTopic(topic);
        return new Builder<>(topic);
    }

    /**
     * Binds {@code handler} to {@code topic} with default {@link TopicOptions}.
     */
    static <T> TopicHandler<T> forTopic(Class<? extends TopicSpec<T>> topic, TaskHandler<T> handler) {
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

        /** Builds a {@link TopicHandler} bound to the configured {@link TopicSpec}. */
        public TopicHandler<T> handle(TaskHandler<T> handler) {
            Objects.requireNonNull(handler, "handler");
            Class<? extends TopicSpec<T>> boundTopic = this.topic;
            Consumer<TopicOptions.Builder> configurer = this.optionsConfigurer;
            return new TopicHandler<>() {
                @Override
                public Class<? extends TopicSpec<T>> topicSpec() {
                    return boundTopic;
                }

                @Override
                public void configure(TopicOptions.Builder options) {
                    configurer.accept(options);
                }

                @Override
                public Decision handle(Task<T> task) throws Exception {
                    return handler.handle(task);
                }
            };
        }
    }
}
