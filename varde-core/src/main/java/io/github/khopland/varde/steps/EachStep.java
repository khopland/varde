package io.github.khopland.varde.steps;

import java.util.Objects;
import java.util.Set;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

import org.jspecify.annotations.Nullable;

/**
 * A pipeline step run once per task still active in the batch.
 *
 * <p>Return {@link Decision#success()} to pass the task on to the next step; any other decision
 * stops the task there and becomes its outcome. An exception counts as {@link Decision#retry}
 * for this task only, except {@link SupplementException} which indicates a wiring defect.
 *
 * <p>Steps that read or write values via {@link TaskSupplement} declare their keys with
 * {@link #requires}, {@link #provides}, and {@link #caches} (or use the typed factories in
 * {@link Steps}). At runtime, {@link Pipeline} restricts the {@link TaskSupplement} view strictly
 * to the declared keys.
 *
 * @param <T> payload type
 */
@FunctionalInterface
public interface EachStep<T> {

    Decision apply(Task<T> task, TaskSupplement supplement) throws Exception;

    /** Keys this step reads that must be provided or cached upstream. */
    default Set<SupplementKey<?>> requiredKeys() {
        return Set.of();
    }

    /** Keys this step exclusively produces (must not duplicate another provider or race in parallel). */
    default Set<SupplementKey<?>> providedKeys() {
        return Set.of();
    }

    /** Keys this step lazily computes via {@link TaskSupplement#computeIfAbsent} (safe across parallel branches). */
    default Set<SupplementKey<?>> cachedKeys() {
        return Set.of();
    }

    /** Returns a copy of this step declaring additional required keys. */
    default EachStep<T> requires(SupplementKey<?>... keys) {
        return StepContract.wrapEach(this, StepContract.ofEach(this).withRequired(keys));
    }

    /** Returns a copy of this step declaring additional provided keys. */
    default EachStep<T> provides(SupplementKey<?>... keys) {
        return StepContract.wrapEach(this, StepContract.ofEach(this).withProvided(keys));
    }

    /** Returns a copy of this step declaring additional lazily cached keys. */
    default EachStep<T> caches(SupplementKey<?>... keys) {
        return StepContract.wrapEach(this, StepContract.ofEach(this).withCached(keys));
    }

    /** The name {@link PipelineObserver} reports for this step (default: none; a description from its keys is used). */
    default @Nullable String stepName() {
        return null;
    }

    /** Returns a copy of this step that {@link PipelineObserver} reports as {@code name}. */
    default EachStep<T> named(String name) {
        return StepContract.wrapEach(this, StepContract.ofEach(this), Objects.requireNonNull(name, "name"));
    }
}
