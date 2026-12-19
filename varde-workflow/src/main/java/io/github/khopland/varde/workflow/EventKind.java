package io.github.khopland.varde.workflow;

/** Kind of durable checkpoint recorded in {@code varde.workflow_event}. */
public enum EventKind {
    STEP((short) 0),
    TRANSACT((short) 1),
    TIMER((short) 2),
    SIGNAL((short) 3),
    BRANCH((short) 4),
    CHILD_START((short) 5),
    CHILD_DONE((short) 6),
    PARALLEL((short) 7),
    COMPENSATION((short) 8),
    WAIT_ANY((short) 9),
    PUSH((short) 10),
    STATE((short) 11);

    private final short code;

    EventKind(short code) {
        this.code = code;
    }

    short code() {
        return code;
    }

    static EventKind fromCode(short code) {
        for (EventKind k : values()) {
            if (k.code == code) {
                return k;
            }
        }
        throw new IllegalArgumentException("Unknown EventKind code: " + code);
    }
}
