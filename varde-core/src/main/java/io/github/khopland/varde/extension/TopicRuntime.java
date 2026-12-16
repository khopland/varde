package io.github.khopland.varde.extension;

import java.util.Objects;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

import org.jspecify.annotations.Nullable;

/**
 * Runtime metadata for a topic mounted on or unmounted from a running
 * {@link io.github.khopland.varde.Varde} engine.
 *
 * @param topicId   persisted Postgres topic ID in {@code varde.topic}
 * @param ref       typed topic reference
 * @param options   effective topic options, or {@code null} for non-owning producer-only topics
 * @param hasWorker true when this node runs local worker threads for this topic
 */
public record TopicRuntime(
    short topicId,
    TopicRef<?> ref,
    @Nullable TopicOptions options,
    boolean hasWorker
) {
    public TopicRuntime {
        Objects.requireNonNull(ref, "ref");
    }

    /** Convenience accessor for the topic name. */
    public String name() {
        return ref.name();
    }
}
