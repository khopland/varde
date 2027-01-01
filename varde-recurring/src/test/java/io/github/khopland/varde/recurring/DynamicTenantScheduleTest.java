package io.github.khopland.varde.recurring;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.junit.VardeTester;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end test of the dynamic / per-tenant recurring schedule pattern documented in {@code docs/schedules.md}:
 * a {@link Ordering#SINGULAR} + {@code replaceable(true)} topic where each tenant's cron config lives in an
 * application table and each firing schedules the next in {@link Task#onCommit}.
 */
class DynamicTenantScheduleTest {

    static final TopicRef<Void> TENANT_REPORT = TopicRef.keyOnly("tenant-report");

    record Fired(String tenantId, Instant at) {}

    record TenantSchedule(String cron, ZoneId zone, boolean enabled) {}

    private final List<Fired> fired = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.topic(
            TENANT_REPORT,
            opts -> opts.ordering(Ordering.SINGULAR).replaceable(true),
            this::handleReport
        ));

    @BeforeEach
    void createScheduleTable() throws SQLException {
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement()) {
            st.execute("""
                CREATE TABLE tenant_schedule (
                    tenant_id TEXT PRIMARY KEY,
                    cron_expr TEXT NOT NULL,
                    zone_id   TEXT NOT NULL,
                    enabled   BOOLEAN NOT NULL
                )
                """);
        }
    }

    private Decision handleReport(Task<Void> task) {
        String tenantId = task.identifier();
        Instant runTime = simulatedNow();
        fired.add(new Fired(tenantId, runTime));

        task.onCommit(conn -> {
            TenantSchedule cfg = loadSchedule(conn, tenantId);
            if (cfg != null && cfg.enabled()) {
                Instant nextRun = CronExpression.parse(cfg.cron()).nextAfter(runTime, cfg.zone());
                task.push(TaskDraft.builder(TENANT_REPORT, tenantId)
                    .replace()
                    .runAt(nextRun)
                    .build());
            }
        });
        return Decision.success();
    }

    private void saveSchedule(String tenantId, String cron, ZoneId zone, boolean enabled) throws SQLException {
        CronExpression parsed = CronExpression.parse(cron);
        Varde.Pusher pusher;
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            try (PreparedStatement ps = conn.prepareStatement("""
                INSERT INTO tenant_schedule (tenant_id, cron_expr, zone_id, enabled)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (tenant_id) DO UPDATE
                SET cron_expr = EXCLUDED.cron_expr,
                    zone_id   = EXCLUDED.zone_id,
                    enabled   = EXCLUDED.enabled
                """)) {
                ps.setString(1, tenantId);
                ps.setString(2, cron);
                ps.setString(3, zone.getId());
                ps.setBoolean(4, enabled);
                ps.executeUpdate();
            }
            pusher = ext.varde().on(conn);
            if (enabled) {
                Instant nextRun = parsed.nextAfter(simulatedNow(), zone);
                pusher.push(TaskDraft.builder(TENANT_REPORT, tenantId)
                    .replace()
                    .runAt(nextRun)
                    .build());
            } else {
                pusher.cancelPending(TENANT_REPORT, tenantId);
            }
            conn.commit();
        }
        pusher.afterCommit();
    }

    private @Nullable TenantSchedule loadSchedule(Connection conn, String tenantId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
            "SELECT cron_expr, zone_id, enabled FROM tenant_schedule WHERE tenant_id = ?")) {
            ps.setString(1, tenantId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new TenantSchedule(
                    rs.getString(1),
                    ZoneId.of(rs.getString(2)),
                    rs.getBoolean(3)
                );
            }
        }
    }

    private Instant simulatedNow() {
        return Instant.now().plus(ext.clockOffset());
    }

    private void advancePast(Instant target) {
        Duration delta = Duration.between(simulatedNow(), target).plusSeconds(1);
        if (!delta.isNegative() && !delta.isZero()) {
            ext.tester().advanceClock(delta);
        }
    }

    private List<VardeAdmin.QueuedTask> scheduledTasksFor(String tenantId) {
        return ext.varde().admin().topic(TENANT_REPORT).queuedTasks(null, 0, 100).stream()
            .filter(t -> t.identifier().equals(tenantId))
            .toList();
    }

    @Test
    void tenantScheduleTicksUpdatesWithReplaceAndCancelsCleanly() throws Exception {
        VardeTester tester = ext.tester();
        ZoneId utc = ZoneOffset.UTC;

        // 1. Create a tenant schedule firing every hour on the hour and advance across 3 ticks
        saveSchedule("tenant-a", "0 * * * *", utc, true);
        assertThat(tester.step(TENANT_REPORT)).isZero();

        for (int tick = 1; tick <= 3; tick++) {
            List<VardeAdmin.QueuedTask> waiting = scheduledTasksFor("tenant-a");
            assertThat(waiting).hasSize(1);
            Instant due = waiting.getFirst().runAt();

            advancePast(due);
            assertThat(tester.step(TENANT_REPORT)).isEqualTo(1);
            assertThat(fired).hasSize(tick);
            assertThat(fired.getLast().tenantId()).isEqualTo("tenant-a");
            // Next tick is already scheduled in the future, so stepping without moving the clock runs nothing
            assertThat(tester.step(TENANT_REPORT)).isZero();
        }

        // Verify consecutive hourly firings were ~1 hour apart
        Instant firstRun = fired.get(0).at();
        Instant secondRun = fired.get(1).at();
        Instant thirdRun = fired.get(2).at();
        assertThat(Duration.between(firstRun, secondRun)).isBetween(Duration.ofMinutes(59), Duration.ofMinutes(61));
        assertThat(Duration.between(secondRun, thirdRun)).isBetween(Duration.ofMinutes(59), Duration.ofMinutes(61));

        // 2. Update the tenant's cron to every 15 minutes using Insertion.REPLACE
        Instant oldScheduledAt = scheduledTasksFor("tenant-a").getFirst().runAt();
        saveSchedule("tenant-a", "*/15 * * * *", utc, true);

        List<VardeAdmin.QueuedTask> afterReplace = scheduledTasksFor("tenant-a");
        assertThat(afterReplace).hasSize(1);
        Instant replacedAt = afterReplace.getFirst().runAt();
        assertThat(replacedAt).isBefore(oldScheduledAt);

        // Advance across 2 ticks at the new 15-minute cadence
        for (int i = 0; i < 2; i++) {
            Instant due = scheduledTasksFor("tenant-a").getFirst().runAt();
            advancePast(due);
            assertThat(tester.step(TENANT_REPORT)).isEqualTo(1);
        }
        assertThat(fired).hasSize(5);
        assertThat(Duration.between(fired.get(3).at(), fired.get(4).at()))
            .isBetween(Duration.ofMinutes(14), Duration.ofMinutes(16));

        // 3. Disable / cancel the tenant's schedule with cancelPending
        saveSchedule("tenant-a", "*/15 * * * *", utc, false);
        assertThat(scheduledTasksFor("tenant-a")).isEmpty();

        tester.advanceClock(Duration.ofHours(2));
        assertThat(tester.step(TENANT_REPORT)).isZero();
        assertThat(fired).hasSize(5);
    }
}
