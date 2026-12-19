package io.github.khopland.varde.workflow;

/** What happens to a child workflow run when its parent run is cancelled or terminated. */
public enum OnParentCancel {
    /** Request cancellation of the child run too (default). */
    PROPAGATE((short) 0),
    /** Leave the child run running independently. */
    ABANDON((short) 1);

    private final short code;

    OnParentCancel(short code) {
        this.code = code;
    }

    short code() {
        return code;
    }

    static OnParentCancel fromCode(short code) {
        return switch (code) {
            case 0 -> PROPAGATE;
            case 1 -> ABANDON;
            default -> throw new IllegalArgumentException("Unknown OnParentCancel code: " + code);
        };
    }
}
