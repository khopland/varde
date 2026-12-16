package io.github.khopland.varde.flow;

/** What happens to a child workflow run when its parent run is cancelled or terminated. */
public enum OnParentCancel {

    /** Requests cancellation of the child run (and recursively its propagating children). */
    PROPAGATE(0),

    /** Leaves the child run running independently when the parent is cancelled or terminated. */
    ABANDON(1);

    private final short code;

    OnParentCancel(int code) {
        this.code = (short) code;
    }

    short code() {
        return code;
    }

    static OnParentCancel fromCode(int code) {
        return switch (code) {
            case 0 -> PROPAGATE;
            case 1 -> ABANDON;
            default -> throw new IllegalArgumentException("Unknown OnParentCancel code: " + code);
        };
    }
}
