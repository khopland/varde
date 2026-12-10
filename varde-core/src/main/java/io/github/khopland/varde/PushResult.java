package io.github.khopland.varde;

/**
 * Outcome of pushing a single task.
 */
public record PushResult(long taskId, Status status) {

    public enum Status {
        ENQUEUED,
        COALESCED,
        DEDUPLICATED;

        public static Status fromCode(short code) {
            return switch (code) {
                case 0 -> ENQUEUED;
                case 1 -> COALESCED;
                case 2 -> DEDUPLICATED;
                default -> throw new IllegalArgumentException("Unknown push status code: " + code);
            };
        }
    }
}
