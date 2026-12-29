package io.github.khopland.varde.extension;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Point-in-time read-only snapshot of Varde's JDBC connection pool utilization and recent
 * pool-starvation wait pressure, exposed to extensions via {@link ExtensionContext#poolUsage()}.
 */
public final class PoolUsage {

    private final int maximumSize;
    private final int openConnections;
    private final int activeConnections;
    private final int threadsAwaitingConnection;
    private final Duration longestWait;

    private PoolUsage(
        int maximumSize,
        int openConnections,
        int activeConnections,
        int threadsAwaitingConnection,
        Duration longestWait
    ) {
        if (maximumSize < 1) {
            throw new IllegalArgumentException("maximumSize must be >= 1 (got " + maximumSize + ")");
        }
        if (openConnections < 0) {
            throw new IllegalArgumentException("openConnections must be >= 0 (got " + openConnections + ")");
        }
        if (activeConnections < 0) {
            throw new IllegalArgumentException("activeConnections must be >= 0 (got " + activeConnections + ")");
        }
        if (threadsAwaitingConnection < 0) {
            throw new IllegalArgumentException(
                "threadsAwaitingConnection must be >= 0 (got " + threadsAwaitingConnection + ")");
        }
        Objects.requireNonNull(longestWait, "longestWait");
        if (longestWait.isNegative()) {
            throw new IllegalArgumentException("longestWait must be >= 0 (got " + longestWait + ")");
        }
        this.maximumSize = maximumSize;
        this.openConnections = openConnections;
        this.activeConnections = activeConnections;
        this.threadsAwaitingConnection = threadsAwaitingConnection;
        this.longestWait = longestWait;
    }

    /** Creates a snapshot with all fields specified. */
    public static PoolUsage of(
        int maximumSize,
        int openConnections,
        int activeConnections,
        int threadsAwaitingConnection,
        Duration longestWait
    ) {
        return new PoolUsage(maximumSize, openConnections, activeConnections, threadsAwaitingConnection, longestWait);
    }

    /** Starts a builder for a pool with the given {@code maximumSize}. */
    public static Builder builder(int maximumSize) {
        return new Builder(maximumSize);
    }

    /** Maximum connections the pool may open ({@code >= 1}). */
    public int maximumSize() {
        return maximumSize;
    }

    /** Currently open physical connections ({@code >= 0}). */
    public int openConnections() {
        return openConnections;
    }

    /** Connections currently checked out ({@code >= 0}). */
    public int activeConnections() {
        return activeConnections;
    }

    /** Callers currently blocked waiting for a connection ({@code >= 0}). */
    public int threadsAwaitingConnection() {
        return threadsAwaitingConnection;
    }

    /**
     * Longest recent connection wait observed by Varde while the pool had no room to open another
     * connection, or {@link Duration#ZERO} when no recent wait was observed.
     */
    public Duration longestWait() {
        return longestWait;
    }

    /** Active connections as a fraction of {@link #maximumSize()}. */
    public double utilization() {
        return (double) activeConnections / maximumSize;
    }

    /** Connections remaining before {@link #maximumSize()} is reached (clamped at 0). */
    public int headroom() {
        return Math.max(0, maximumSize - activeConnections);
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof PoolUsage other
            && maximumSize == other.maximumSize
            && openConnections == other.openConnections
            && activeConnections == other.activeConnections
            && threadsAwaitingConnection == other.threadsAwaitingConnection
            && longestWait.equals(other.longestWait);
    }

    @Override
    public int hashCode() {
        return Objects.hash(maximumSize, openConnections, activeConnections, threadsAwaitingConnection, longestWait);
    }

    @Override
    public String toString() {
        return "PoolUsage["
            + "maximumSize=" + maximumSize
            + ", openConnections=" + openConnections
            + ", activeConnections=" + activeConnections
            + ", threadsAwaitingConnection=" + threadsAwaitingConnection
            + ", longestWait=" + longestWait
            + ']';
    }

    public static final class Builder {
        private final int maximumSize;
        private int openConnections;
        private int activeConnections;
        private int threadsAwaitingConnection;
        private Duration longestWait = Duration.ZERO;

        private Builder(int maximumSize) {
            this.maximumSize = maximumSize;
        }

        public Builder openConnections(int openConnections) {
            this.openConnections = openConnections;
            return this;
        }

        public Builder activeConnections(int activeConnections) {
            this.activeConnections = activeConnections;
            return this;
        }

        public Builder threadsAwaitingConnection(int threadsAwaitingConnection) {
            this.threadsAwaitingConnection = threadsAwaitingConnection;
            return this;
        }

        public Builder longestWait(Duration longestWait) {
            this.longestWait = Objects.requireNonNull(longestWait, "longestWait");
            return this;
        }

        public PoolUsage build() {
            return new PoolUsage(
                maximumSize, openConnections, activeConnections, threadsAwaitingConnection, longestWait);
        }
    }
}
