package io.github.khopland.varde;

/**
 * Handler SPI for a single-task Varde topic.
 *
 * <p>Implement {@link #handle(Task)} to define a topic and its virtual-thread worker in one class.
 * Override {@link #configure(TopicOptions.Builder)} only when customizing per-topic options in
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
}
