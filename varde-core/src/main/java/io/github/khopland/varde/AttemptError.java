package io.github.khopland.varde;

import java.time.Instant;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jspecify.annotations.Nullable;

/**
 * One failed attempt. {@code attempt} is the claim token of the failed run; {@code node} is null when the
 * node row has since been pruned. Only the latest attempt has a {@code trace}, if it was not the first or the
 * task became a dead letter: the stack trace of the exception and its causes, shortened to where each was thrown and the
 * application's own lines.
 */
public final class AttemptError {

    private final int attempt;
    private final Instant failedAt;
    private final @Nullable String node;
    private final AttemptKind kind;
    private final @Nullable String error;
    private final @Nullable String trace;

    AttemptError(
        int attempt, Instant failedAt, @Nullable String node, AttemptKind kind, @Nullable String error, @Nullable String trace
    ) {
        this.attempt = attempt;
        this.failedAt = Objects.requireNonNull(failedAt, "failedAt");
        this.node = node;
        this.kind = Objects.requireNonNull(kind, "kind");
        this.error = error;
        this.trace = trace;
    }

    @JsonProperty("attempt")
    public int attempt() {
        return attempt;
    }

    @JsonProperty("failedAt")
    public Instant failedAt() {
        return failedAt;
    }

    @JsonProperty("node")
    public @Nullable String node() {
        return node;
    }

    @JsonProperty("kind")
    public AttemptKind kind() {
        return kind;
    }

    @JsonProperty("error")
    public @Nullable String error() {
        return error;
    }

    @JsonProperty("trace")
    public @Nullable String trace() {
        return trace;
    }

    public static Builder builder(int attempt, Instant failedAt, AttemptKind kind) {
        return new Builder(attempt, failedAt, kind);
    }

    public Builder toBuilder() {
        return new Builder(attempt, failedAt, kind)
            .node(node)
            .error(error)
            .trace(trace);
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof AttemptError other
            && attempt == other.attempt
            && failedAt.equals(other.failedAt)
            && Objects.equals(node, other.node)
            && kind == other.kind
            && Objects.equals(error, other.error)
            && Objects.equals(trace, other.trace);
    }

    @Override
    public int hashCode() {
        return Objects.hash(attempt, failedAt, node, kind, error, trace);
    }

    @Override
    public String toString() {
        return "AttemptError["
            + "attempt=" + attempt
            + ", failedAt=" + failedAt
            + ", node=" + node
            + ", kind=" + kind
            + ", error=" + error
            + ", trace=" + trace
            + ']';
    }

    /** Builder for {@link AttemptError}. */
    public static final class Builder {
        private final int attempt;
        private final Instant failedAt;
        private final AttemptKind kind;
        private @Nullable String node;
        private @Nullable String error;
        private @Nullable String trace;

        private Builder(int attempt, Instant failedAt, AttemptKind kind) {
            this.attempt = attempt;
            this.failedAt = Objects.requireNonNull(failedAt, "failedAt");
            this.kind = Objects.requireNonNull(kind, "kind");
        }

        public Builder node(@Nullable String node) {
            this.node = node;
            return this;
        }

        public Builder error(@Nullable String error) {
            this.error = error;
            return this;
        }

        public Builder trace(@Nullable String trace) {
            this.trace = trace;
            return this;
        }

        public AttemptError build() {
            return new AttemptError(attempt, failedAt, node, kind, error, trace);
        }
    }
}
