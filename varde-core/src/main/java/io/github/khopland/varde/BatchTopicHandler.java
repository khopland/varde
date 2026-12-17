package io.github.khopland.varde;

import java.util.List;
import java.util.Map;

/**
 * Handler SPI for a batch-processing Varde topic.
 *
 * <p>Implement {@link #handle(List)} to process a claimed batch of tasks together. Override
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
}
