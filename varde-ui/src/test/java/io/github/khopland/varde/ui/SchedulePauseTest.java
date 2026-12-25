package io.github.khopland.varde.ui;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.VardeScheduler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class SchedulePauseTest {

    @VardeName("ui-ticks")
    interface TicksTopic extends TopicSpec<String> {}

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing();

    @Test
    void resumingFromTheDashboardSkipsTheTimesThatPassedWhilePaused() throws Exception {
        try (VardeScheduler scheduler = new VardeScheduler(
                 ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), () -> Duration.ZERO);
             Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            scheduler.register(RecurringSchedule.fixedRate("hourly", TicksTopic.class, "hourly", "x", Duration.ofHours(1)));
            scheduler.register(RecurringSchedule.cron("yearly", TicksTopic.class, "yearly", "x", "0 0 1 1 *", ZoneOffset.UTC));
            Map<String, Instant> registered = nextFires();
            for (String name : registered.keySet()) {
                assertThat(UiQueries.setSchedulePaused(ext.dataSource(), name, true)).isTrue();
            }
            st.execute("UPDATE varde.schedule SET next_fire_at = next_fire_at - interval '25 hours' WHERE name = 'hourly'");
            st.execute("UPDATE varde.schedule SET next_fire_at = now() - interval '1 day' WHERE name = 'yearly'");
            assertThat(scheduler.fireDueOnce()).isZero();

            for (String name : registered.keySet()) {
                assertThat(UiQueries.setSchedulePaused(ext.dataSource(), name, false)).isTrue();
            }

            assertThat(nextFires().get("hourly")).isEqualTo(registered.get("hourly"));
            assertThat(scheduler.fireDueOnce()).isZero();
            assertThat(nextFires()).isEqualTo(registered);

            // Resuming a schedule that runs leaves a due time alone
            st.execute("UPDATE varde.schedule SET next_fire_at = now() - interval '1 minute' WHERE name = 'hourly'");
            UiQueries.setSchedulePaused(ext.dataSource(), "hourly", false);
            assertThat(scheduler.fireDueOnce()).isEqualTo(1);
        }
    }

    private Map<String, Instant> nextFires() {
        Function<UiQueries.ScheduleRow, Instant> nextFireAt = UiQueries.ScheduleRow::nextFireAt;
        return UiQueries.listSchedules(ext.dataSource()).stream()
            .collect(Collectors.toMap(UiQueries.ScheduleRow::name, nextFireAt));
    }

    @Test
    void resumingFromTheDashboardKeepsTheGridOfAFixedRateThatHadFailed() throws Exception {
        try (VardeScheduler scheduler = new VardeScheduler(
                 ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), () -> Duration.ZERO);
             Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            scheduler.register(RecurringSchedule.fixedRate("hourly", TicksTopic.class, "hourly", "x", Duration.ofHours(1)));
            Instant registered = nextFires().get("hourly");
            // A failed firing: the slot it was due in, and a retry a bit later
            st.execute("UPDATE varde.schedule SET phase_at = next_fire_at - interval '2 hours', "
                + "next_fire_at = next_fire_at - interval '2 hours' + interval '7 minutes'");
            assertThat(UiQueries.setSchedulePaused(ext.dataSource(), "hourly", true)).isTrue();

            assertThat(UiQueries.setSchedulePaused(ext.dataSource(), "hourly", false)).isTrue();

            assertThat(nextFires().get("hourly")).isEqualTo(registered);
        }
    }
}
