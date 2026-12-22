package io.github.khopland.varde.workflow;

/** How far a journal entry has come. */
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
