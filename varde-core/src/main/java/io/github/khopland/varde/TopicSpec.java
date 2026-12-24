package io.github.khopland.varde;

import io.github.khopland.varde.extension.SpecResolver;

import org.jspecify.annotations.Nullable;

/**
 * Typed identity contract for a Varde topic.
 *
 * <p>In a single-service application, handler classes implement {@link TopicHandler},
 * {@link KeyTopicHandler}, {@link BatchTopicHandler}, or {@link PipelineHandler} directly (all of
 * which extend {@code TopicSpec}). In multi-service setups where producers and workers live in separate
 * artifacts, define a shared marker sub-interface extending {@code TopicSpec<T>} and have the
 * worker implement both that sub-interface and {@link TopicHandler}, or bind one inline with
 * {@link TopicHandler#forTopic(Class)}, {@link KeyTopicHandler#forTopic(Class)},
 * {@link BatchTopicHandler#forTopic(Class)}, or {@link Pipeline#forTopic(Class)}.
 *
 * <p>Use {@link VardeName} to pin an explicit topic name; otherwise {@link SpecResolver} derives a
 * kebab-case name from the spec/handler class name.
 *
 * @param <T> payload type ({@link Void} for key-only topics)
 */
public interface TopicSpec<T> {

    /**
     * Optional {@link TopicSpec} class identifying this handler's topic name and payload type.
     * When {@code null} (the default), {@link SpecResolver} derives both from this handler's class.
     */
    default @Nullable Class<? extends TopicSpec<T>> topicSpec() {
        return null;
    }
}
