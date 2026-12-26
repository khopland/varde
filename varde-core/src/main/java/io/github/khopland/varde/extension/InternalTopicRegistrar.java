package io.github.khopland.varde.extension;

import java.time.Duration;

/**
 * Pre-start callback passed to {@link TopicExtension#onBeforeStart(InternalTopicRegistrar)} so
 * companion modules (such as {@code varde-feed} and {@code varde-workflow}) can freeze their own
 * registries and register driver topics right before the core engine freezes its topology.
 */
@FunctionalInterface
public interface InternalTopicRegistrar {

    void register(InternalTopic<?> topic);

    /**
     * How long a handler may run when the application has not said so: {@code usual}, or far longer while the JVM is being
     * debugged, since a handler may then wait at a breakpoint.
     */
    default Duration defaultDeadline(Duration usual) {
        return usual;
    }
}
