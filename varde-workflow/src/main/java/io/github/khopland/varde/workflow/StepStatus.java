package io.github.khopland.varde.workflow;

import org.jetbrains.annotations.ApiStatus.Experimental;

/** How far a journal entry has come. */
@Experimental
public enum StepStatus {
    OK,
    /** A child that did not complete. */
    FAILED,
    /** A wait with a deadline that is still to come. */
    PENDING,
    TIMED_OUT,
    /** A step that kept failing, whose error handler let the run continue. */
    SKIPPED
}
