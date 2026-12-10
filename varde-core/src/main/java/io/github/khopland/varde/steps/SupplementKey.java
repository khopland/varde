package io.github.khopland.varde.steps;

/**
 * Identity-keyed typed handle for a value carried through a {@link Pipeline} batch.
 *
 * <p>Scope is encoded in the subtype: {@link TaskKey} stores one value per task, while
 * {@link BatchKey} stores one value shared by the whole batch. Two keys are equal only by object
 * identity ({@code ==}), so unrelated steps can never collide even when they store the same Java
 * type, and generic types such as {@code TaskKey<List<Line>>} need no {@code TypeRef}.
 *
 * @param <V> value type
 */
public sealed interface SupplementKey<V> permits TaskKey, BatchKey {

    /** Human-readable name shown in validation and runtime error messages. */
    String name();
}
