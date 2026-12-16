package io.github.khopland.varde.flow;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/** Options for starting a child workflow run via {@link Flow#startChild}. */
public final class ChildOptions {

    private static final ChildOptions DEFAULTS = builder().build();

    private final @Nullable String businessKey;
    private final StartOptions startOptions;
    private final OnParentCancel onParentCancel;

    private ChildOptions(Builder builder) {
        this.businessKey = builder.businessKey;
        this.startOptions = builder.startOptions;
        this.onParentCancel = builder.onParentCancel;
    }

    public static ChildOptions defaults() {
        return DEFAULTS;
    }

    public static ChildOptions withKey(String businessKey) {
        return builder().businessKey(businessKey).build();
    }

    public static ChildOptions abandoned() {
        return builder().onParentCancel(OnParentCancel.ABANDON).build();
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Optional explicit business key for the child run; null uses a deterministic parent-scoped key. */
    public @Nullable String businessKey() {
        return businessKey;
    }

    public StartOptions startOptions() {
        return startOptions;
    }

    public OnParentCancel onParentCancel() {
        return onParentCancel;
    }

    public static final class Builder {
        private @Nullable String businessKey;
        private StartOptions startOptions = StartOptions.defaults();
        private OnParentCancel onParentCancel = OnParentCancel.PROPAGATE;

        private Builder() {}

        public Builder businessKey(@Nullable String businessKey) {
            this.businessKey = businessKey;
            return this;
        }

        public Builder startOptions(StartOptions startOptions) {
            this.startOptions = Objects.requireNonNull(startOptions, "startOptions");
            return this;
        }

        public Builder onParentCancel(OnParentCancel onParentCancel) {
            this.onParentCancel = Objects.requireNonNull(onParentCancel, "onParentCancel");
            return this;
        }

        public ChildOptions build() {
            return new ChildOptions(this);
        }
    }
}
