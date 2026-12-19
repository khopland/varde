package io.github.khopland.varde.workflow;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/** Options for starting a child workflow from a parent workflow step. */
public record ChildOptions(
    @Nullable String businessKey,
    OnParentCancel onParentCancel,
    StartOptions startOptions
) {

    private static final ChildOptions DEFAULTS = new ChildOptions(null, OnParentCancel.PROPAGATE, StartOptions.defaults());

    public ChildOptions {
        Objects.requireNonNull(onParentCancel, "onParentCancel");
        Objects.requireNonNull(startOptions, "startOptions");
        if (businessKey != null && businessKey.isBlank()) {
            throw new IllegalArgumentException("businessKey must not be blank");
        }
    }

    public static ChildOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private @Nullable String businessKey;
        private OnParentCancel onParentCancel = OnParentCancel.PROPAGATE;
        private StartOptions startOptions = StartOptions.defaults();

        private Builder() {}

        public Builder businessKey(String businessKey) {
            this.businessKey = Objects.requireNonNull(businessKey, "businessKey");
            return this;
        }

        public Builder onParentCancel(OnParentCancel onParentCancel) {
            this.onParentCancel = Objects.requireNonNull(onParentCancel, "onParentCancel");
            return this;
        }

        public Builder startOptions(StartOptions startOptions) {
            this.startOptions = Objects.requireNonNull(startOptions, "startOptions");
            return this;
        }

        public ChildOptions build() {
            return new ChildOptions(businessKey, onParentCancel, startOptions);
        }
    }
}
