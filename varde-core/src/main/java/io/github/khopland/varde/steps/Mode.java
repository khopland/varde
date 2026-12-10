package io.github.khopland.varde.steps;

/** How an {@link EachStep} goes through the tasks of a batch. */
public enum Mode {

    /** Every task at once, each on a virtual thread of its own. */
    PARALLEL,

    /** One task after another, in batch order: for side effects whose order matters. */
    SEQUENTIAL
}
