package io.github.khopland.varde.workflow;

/** Lifecycle state of a workflow run in {@code varde.workflow_run}. */
public enum RunStatus {
    RUNNING((short) 0, false),
    WAITING((short) 1, false),
    COMPENSATING((short) 2, false),
    COMPLETED((short) 3, true),
    FAILED((short) 4, true),
    CANCELLED((short) 5, true),
    TERMINATED((short) 6, true),
    STUCK((short) 7, false),
    COMPENSATION_FAILED((short) 8, false);

    private final short code;
    private final boolean terminal;

    RunStatus(short code, boolean terminal) {
        this.code = code;
        this.terminal = terminal;
    }

    short code() {
        return code;
    }

    /** True once the run has finished and will not activate again unless reopened by an operator. */
    public boolean isTerminal() {
        return terminal;
    }

    /** True while the run is still open (not terminal). */
    public boolean isOpen() {
        return !terminal;
    }

    static RunStatus fromCode(short code) {
        for (RunStatus s : values()) {
            if (s.code == code) {
                return s;
            }
        }
        throw new IllegalArgumentException("Unknown RunStatus code: " + code);
    }
}
