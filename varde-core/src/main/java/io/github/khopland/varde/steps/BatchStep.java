package io.github.khopland.varde.steps;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

import org.jspecify.annotations.Nullable;

/**
 * A pipeline step run once with every task still active in the batch, for work done in bulk:
 * one fetch for the whole batch, one insert, one remote call.
 *
 * <p>Return decisions keyed by {@link Task#id()} for the tasks that should not simply go on; a
 * task left out of the map goes on as {@link Decision#success()}. An exception counts as
 * {@link Decision#retry} for every task the step was given, except {@link SupplementException}
 * which indicates a wiring defect.
 *
 * <p>Steps that read or write values via {@link BatchSupplement} declare their keys with
 * {@link #requires}, {@link #provides}, and {@link #caches} (or use the typed factories in
 * {@link Steps}). At runtime, {@link Pipeline} restricts the {@link BatchSupplement} view strictly
 * to the declared keys.
 *
 * @param <T> payload type
 */
@FunctionalInterface
public interface BatchStep<T> {

    Map<Long, Decision> apply(List<Task<T>> tasks, BatchSupplement supplement) throws Exception;

    /** Keys this step reads that must be provided or cached upstream. */
    default Set<SupplementKey<?>> requiredKeys() {
        return Set.of();
    }

    /** Keys this step exclusively produces (must not duplicate another provider or race in parallel). */
    default Set<SupplementKey<?>> providedKeys() {
        return Set.of();
    }

    /** Keys this step lazily computes via {@link BatchSupplement#computeIfAbsent} (safe across parallel branches). */
    default Set<SupplementKey<?>> cachedKeys() {
        return Set.of();
    }

    /** Returns a copy of this step declaring additional required keys. */
    default BatchStep<T> requires(SupplementKey<?>... keys) {
        return StepContract.wrapBatch(this, StepContract.ofBatch(this).withRequired(keys));
    }

    /** Returns a copy of this step declaring additional provided keys. */
    default BatchStep<T> provides(SupplementKey<?>... keys) {
        return StepContract.wrapBatch(this, StepContract.ofBatch(this).withProvided(keys));
    }

    /** Returns a copy of this step declaring additional lazily cached keys. */
    default BatchStep<T> caches(SupplementKey<?>... keys) {
        return StepContract.wrapBatch(this, StepContract.ofBatch(this).withCached(keys));
    }

    /** The name {@link PipelineObserver} reports for this step (default: none; a description from its keys is used). */
    default @Nullable String stepName() {
        return null;
    }

    /** Returns a copy of this step that {@link PipelineObserver} reports as {@code name}. */
    default BatchStep<T> named(String name) {
        return StepContract.wrapBatch(this, StepContract.ofBatch(this), Objects.requireNonNull(name, "name"));
    }
}
