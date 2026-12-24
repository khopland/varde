package io.github.khopland.varde;

import io.github.khopland.varde.extension.SpecResolver;

import java.util.Objects;
import java.util.function.Consumer;

/**
 * Handler SPI for a payload-less key-only Varde topic.
 *
 * <p>Implement {@link #handle(String)} on a class (for example a Spring {@code @Component}), or
 * bind a {@link KeyTopicSpec} inline with {@link #forTopic(Class)}.
 * Override {@link #configure(TopicOptions.Builder)} only when customizing options in code.
 */
@FunctionalInterface
public interface KeyTopicHandler extends KeyTopicSpec {

    Decision handle(String identifier) throws Exception;

    /**
     * Optional hook to customize this topic's {@link TopicOptions} starting from engine defaults.
     */
    default void configure(TopicOptions.Builder options) {}

    /**
     * Starts a fluent builder that configures {@link TopicOptions} and a key-only handler for
     * {@code topic}, returning a {@link KeyTopicHandler} ready for {@link Varde.Builder#handler}
     * or Spring {@code @Bean} auto-discovery.
     */
    static Builder forTopic(Class<? extends KeyTopicSpec> topic) {
        SpecResolver.resolveTopic(topic); // fails now rather than at start
        return new Builder(topic);
    }

    /**
     * Binds {@code handler} to {@code topic} with default {@link TopicOptions}.
     */
    static KeyTopicHandler forTopic(Class<? extends KeyTopicSpec> topic, KeyHandler handler) {
        return forTopic(topic).handle(handler);
    }

    /** Fluent builder returned by {@link #forTopic(Class)}. */
    final class Builder {
        private final Class<? extends KeyTopicSpec> topic;
        private Consumer<TopicOptions.Builder> options = _ -> {};

        private Builder(Class<? extends KeyTopicSpec> topic) {
            this.topic = topic;
        }

        /** Customizes this topic's {@link TopicOptions} starting from engine defaults. */
        public Builder configure(Consumer<TopicOptions.Builder> configurer) {
            options = options.andThen(configurer);
            return this;
        }

        /** Builds a {@link KeyTopicHandler} bound to the configured {@link KeyTopicSpec}. */
        public KeyTopicHandler handle(KeyHandler handler) {
            return new Bound(topic, options, Objects.requireNonNull(handler, "handler"));
        }

        private record Bound(
            Class<? extends KeyTopicSpec> topicSpec, Consumer<TopicOptions.Builder> options, KeyHandler handler
        ) implements KeyTopicHandler {
            @Override
            public void configure(TopicOptions.Builder builder) {
                options.accept(builder);
            }

            @Override
            public Decision handle(String identifier) throws Exception {
                return handler.handle(identifier);
            }
        }
    }
}
