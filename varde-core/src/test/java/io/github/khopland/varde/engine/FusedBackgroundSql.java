package io.github.khopland.varde.engine;

/** Test-only window onto the package-private fused background statements, for plan audits in other packages. */
public final class FusedBackgroundSql {

    public static final String NODE_TICK = NodeLeaseStore.SQL_TICK;
    public static final String NODE_TICK_WITH_PROGRESS = NodeLeaseStore.SQL_TICK_WITH_PROGRESS;
    public static final String HOUSEKEEP = HousekeepingStore.SQL_HOUSEKEEP;
    public static final String REQUEUE_DEAD = HousekeepingStore.SQL_REQUEUE_DEAD;

    private FusedBackgroundSql() {}
}
