package io.github.khopland.varde.workflow;

/** What happens to a child when its parent is cancelled or terminated. */
public enum OnParentCancel {
    PROPAGATE, ABANDON
}
