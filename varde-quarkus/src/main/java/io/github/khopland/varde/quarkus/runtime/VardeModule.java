package io.github.khopland.varde.quarkus.runtime;

import io.github.khopland.varde.Varde;

/**
 * An optional part of Varde. The build adds a bean of this type for each part that the application has, so what is not on the
 * class path is never loaded.
 */
public interface VardeModule {
    /** Before Varde is built. */
    default void configure(Varde.Builder builder) {}

    /** Before Varde starts, once every bean can be made. */
    default void register() {}

    /** After Varde has started. */
    default void start(Varde varde) {}

    /** Before Varde stops, also if it never started. */
    default void stop() {}
}
