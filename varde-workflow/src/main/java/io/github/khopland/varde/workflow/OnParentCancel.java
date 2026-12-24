package io.github.khopland.varde.workflow;

import org.jetbrains.annotations.ApiStatus.Experimental;

/** What happens to a child when its parent is cancelled or terminated. */
@Experimental
public enum OnParentCancel {
    PROPAGATE, ABANDON
}
