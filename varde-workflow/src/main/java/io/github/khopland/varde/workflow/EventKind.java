package io.github.khopland.varde.workflow;

import org.jetbrains.annotations.ApiStatus.Experimental;

/** What a journal entry is about. */
@Experimental
public enum EventKind {
    STEP, TRANSACT, TIMER, SIGNAL, BRANCH, CHILD_START, CHILD_DONE, PARALLEL, COMPENSATION, WAIT_ANY, PUSH, STATE
}
