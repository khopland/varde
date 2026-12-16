package io.github.khopland.varde.flow;

/** {@code flow_event.kind}: what a journal entry records. */
public enum EventKind {
    STEP((short) 0, "step"),
    TRANSACT((short) 1, "transaction step"),
    TIMER((short) 2, "timer"),
    SIGNAL((short) 3, "signal"),
    NOW((short) 4, "now()"),
    UUID((short) 5, "uuid()"),
    RANDOM((short) 6, "randomLong()"),
    CHILD_START((short) 7, "child start"),
    CHILD_DONE((short) 8, "child wait"),
    PARALLEL((short) 9, "parallel block"),
    VERSION((short) 10, "version marker"),
    COMPENSATION((short) 11, "compensation"),
    WAIT_ANY((short) 12, "wait"),
    STATE((short) 13, "publish");

    private final short code;
    private final String label;

    EventKind(short code, String label) {
        this.code = code;
        this.label = label;
    }

    short code() {
        return code;
    }

    /** Human-readable label for this event kind. */
    public String label() {
        return label;
    }

    /** E.g. {@code step 'charge'}. */
    String describe(String name) {
        return label + " '" + name + "'";
    }

    static EventKind of(short code) {
        for (EventKind kind : values()) {
            if (kind.code == code) {
                return kind;
            }
        }
        throw new IllegalArgumentException("Unknown flow event kind " + code);
    }
}
