package io.github.khopland.varde.steps;

/**
 * How an {@link EachStep} goes through the tasks of a batch: {@link #PARALLEL}, {@link #SEQUENTIAL}, or
 * {@link #concurrent(int) at most n at once}.
 */
public sealed interface Mode permits Mode.Parallel, Mode.Sequential, Mode.Concurrent {

    /** Every task at once, each on a virtual thread of its own. */
    Mode PARALLEL = new Parallel();

    /** One task after another, in batch order: for side effects whose order matters. */
    Mode SEQUENTIAL = new Sequential();

    /**
     * At most {@code maxParallel} tasks at once, each on a virtual thread of its own; for a step that calls a
     * service or pool that only takes so many requests at a time. Tasks start in batch order but may finish in
     * any order. {@code concurrent(1)} is {@link #SEQUENTIAL}.
     */
    static Mode concurrent(int maxParallel) {
        if (maxParallel < 1) {
            throw new IllegalArgumentException("maxParallel must be >= 1");
        }
        return maxParallel == 1 ? SEQUENTIAL : new Concurrent(maxParallel);
    }

    /** The most tasks this mode runs at once ({@link Integer#MAX_VALUE} for {@link #PARALLEL}). */
    int maxParallel();

    /** See {@link Mode#PARALLEL}. */
    record Parallel() implements Mode {
        @Override
        public int maxParallel() {
            return Integer.MAX_VALUE;
        }

        @Override
        public String toString() {
            return "PARALLEL";
        }
    }

    /** See {@link Mode#SEQUENTIAL}. */
    record Sequential() implements Mode {
        @Override
        public int maxParallel() {
            return 1;
        }

        @Override
        public String toString() {
            return "SEQUENTIAL";
        }
    }

    /** See {@link Mode#concurrent(int)}. */
    record Concurrent(int maxParallel) implements Mode {
        public Concurrent {
            if (maxParallel < 2) {
                throw new IllegalArgumentException("maxParallel must be >= 2 (use Mode.SEQUENTIAL for 1)");
            }
        }

        @Override
        public String toString() {
            return "CONCURRENT(" + maxParallel + ")";
        }
    }
}
