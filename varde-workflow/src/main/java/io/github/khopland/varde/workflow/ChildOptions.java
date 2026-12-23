package io.github.khopland.varde.workflow;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * How a step starts a child. Without a business key, the child gets one made of the run and the step. Each method
 * returns a changed copy: {@code ChildOptions.defaults().businessKey("k")}.
 */
@Experimental
public record ChildOptions(@Nullable String businessKey, OnParentCancel onParentCancel, StartOptions startOptions) {

    private static final ChildOptions DEFAULTS = new ChildOptions(null, OnParentCancel.PROPAGATE, StartOptions.defaults());

    public static ChildOptions defaults() {
        return DEFAULTS;
    }

    public ChildOptions businessKey(String key) {
        return new ChildOptions(Checks.notBlank(key, "businessKey"), onParentCancel, startOptions);
    }

    public ChildOptions onParentCancel(OnParentCancel behaviour) {
        return new ChildOptions(businessKey, behaviour, startOptions);
    }

    public ChildOptions startOptions(StartOptions options) {
        return new ChildOptions(businessKey, onParentCancel, options);
    }
}
