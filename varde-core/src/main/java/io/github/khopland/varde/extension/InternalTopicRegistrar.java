package io.github.khopland.varde.extension;

/**
 * Pre-start callback passed to {@link TopicExtension#onBeforeStart(InternalTopicRegistrar)} so
 * companion modules (such as {@code varde-feed} and {@code varde-workflow}) can freeze their own
 * registries and register driver topics right before the core engine freezes its topology.
 */
@FunctionalInterface
public interface InternalTopicRegistrar {

    void register(InternalTopic<?> topic);
}
