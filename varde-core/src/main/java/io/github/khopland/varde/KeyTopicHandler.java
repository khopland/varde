package io.github.khopland.varde;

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
        Objects.requireNonNull(topic, "topic");
        SpecResolver.resolveTopic(topic);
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
        private Consumer<TopicOptions.Builder> optionsConfigurer = _ -> {};

        private Builder(Class<? extends KeyTopicSpec> topic) {
            this.topic = topic;
        }

        /** Customizes this topic's {@link TopicOptions} starting from engine defaults. */
        public Builder configure(Consumer<TopicOptions.Builder> configurer) {
            Objects.requireNonNull(configurer, "configurer");
            Consumer<TopicOptions.Builder> prev = this.optionsConfigurer;
            this.optionsConfigurer = b -> {
                prev.accept(b);
                configurer.accept(b);
            };
            return this;
        }

        /** Builds a {@link KeyTopicHandler} bound to the configured {@link KeyTopicSpec}. */
        public KeyTopicHandler handle(KeyHandler handler) {
            Objects.requireNonNull(handler, "handler");
            Class<? extends KeyTopicSpec> boundTopic = this.topic;
            Consumer<TopicOptions.Builder> configurer = this.optionsConfigurer;
            return new KeyTopicHandler() {
                @Override
                public Class<? extends KeyTopicSpec> topicSpec() {
                    return boundTopic;
                }

                @Override
                public void configure(TopicOptions.Builder options) {
                    configurer.accept(options);
                }

                @Override
                public Decision handle(String identifier) throws Exception {
                    return handler.handle(identifier);
                }
            };
        }
    }
}
