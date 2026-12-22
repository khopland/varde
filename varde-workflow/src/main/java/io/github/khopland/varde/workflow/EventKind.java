package io.github.khopland.varde.workflow;

/** What a journal entry is about. */
public enum EventKind {
    STEP, TRANSACT, TIMER, SIGNAL, BRANCH, CHILD_START, CHILD_DONE, PARALLEL, COMPENSATION, WAIT_ANY, PUSH, STATE
}
