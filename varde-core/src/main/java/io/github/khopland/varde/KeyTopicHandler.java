package io.github.khopland.varde;

/**
 * Handler SPI for a payload-less key-only Varde topic.
 *
 * <p>Implement {@link #handle(String)} to process tasks identified only by their string key.
 * Override {@link #configure(TopicOptions.Builder)} only when customizing options in code.
 */
@FunctionalInterface
public interface KeyTopicHandler extends KeyTopicSpec {

    Decision handle(String identifier) throws Exception;

    /**
     * Optional hook to customize this topic's {@link TopicOptions} starting from engine defaults.
     */
    default void configure(TopicOptions.Builder options) {}
}
