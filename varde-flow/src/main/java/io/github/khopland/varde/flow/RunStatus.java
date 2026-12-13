package io.github.khopland.varde.flow;

/** Where a run is in its life, as stored in {@code flow_run.status}. */
public enum RunStatus {
    /** Queued for or in an activation. */
    RUNNING((short) 0),
    /** Parked until a timer fires (and, later, a signal arrives). */
    WAITING((short) 1),
    /** Running compensations. */
    COMPENSATING((short) 2),
    COMPLETED((short) 3),
    FAILED((short) 4),
    CANCELLED((short) 5),
    TERMINATED((short) 6),
    /**
     * Replay found the workflow code no longer matches the run's journal ({@link NonDeterminismException}) or a
     * stored value can no longer be read. The driver task is dead-lettered: deploy a fix and revive it to resume.
     */
    STUCK((short) 7),
    COMPENSATION_FAILED((short) 8);

    private final short code;

    RunStatus(short code) {
        this.code = code;
    }

    short code() {
        return code;
    }

    /** True for statuses a run never leaves: completed, failed, cancelled and terminated. */
    public boolean isTerminal() {
        return this == COMPLETED || this == FAILED || this == CANCELLED || this == TERMINATED;
    }

    static RunStatus of(short code) {
        for (RunStatus s : values()) {
            if (s.code == code) {
                return s;
            }
        }
        throw new IllegalArgumentException("Unknown flow run status " + code);
    }
}
