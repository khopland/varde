package io.github.khopland.varde.ui;


import io.github.khopland.varde.TopicRef;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.VardeScheduler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

class SchedulePauseTest {

    static final TopicRef<String> TICKS_TOPIC = TopicRef.of("ui-ticks", String.class);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing();

    @Test
    void resumingFromTheDashboardSkipsTheTimesThatPassedWhilePaused() throws Exception {
        try (VardeScheduler scheduler = new VardeScheduler(
                 ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), () -> Duration.ZERO);
             Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            scheduler.register(RecurringSchedule.fixedRate("hourly", TICKS_TOPIC, "hourly", "x", Duration.ofHours(1)));
            scheduler.register(RecurringSchedule.cron("yearly", TICKS_TOPIC, "yearly", "x", "0 0 1 1 *", ZoneOffset.UTC));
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
            scheduler.register(RecurringSchedule.fixedRate("hourly", TICKS_TOPIC, "hourly", "x", Duration.ofHours(1)));
            Instant registered = nextFires().get("hourly");
            // A failed firing: the slot it was due in, and a retry a bit later
            st.execute("UPDATE varde.schedule SET phase_at = next_fire_at - interval '2 hours', "
                + "next_fire_at = next_fire_at - interval '2 hours' + interval '7 minutes'");
            assertThat(UiQueries.setSchedulePaused(ext.dataSource(), "hourly", true)).isTrue();

            assertThat(UiQueries.setSchedulePaused(ext.dataSource(), "hourly", false)).isTrue();

            assertThat(nextFires().get("hourly")).isEqualTo(registered);
        }
    }

    /** The scheduler works out the next time after the resume, so nothing may forget when that was. */
    @ParameterizedTest
    @ValueSource(strings = {"nothing", "register", "triggerNow", "Run now", "Resume", "Pause and Resume"})
    void aTimeThatCameAfterAResumeFromTheDashboardStillFires(String meanwhile) throws Exception {
        RecurringSchedule<String> yearly =
            RecurringSchedule.cron("yearly", TICKS_TOPIC, "yearly", "x", "0 0 1 1 *", ZoneOffset.UTC);
        try (VardeScheduler scheduler = new VardeScheduler(
                 ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), () -> Duration.ZERO);
             Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            scheduler.register(yearly);
            Instant next = nextFires().get("yearly");
            resumeOverdueTwoYearsAgo(st);

            switch (meanwhile) {
                case "nothing" -> {}
                case "register" -> scheduler.register(yearly);
                case "triggerNow" -> scheduler.triggerNow("yearly");
                case "Run now" -> UiQueries.runScheduleNow(ext.dataSource(), ext.varde(), "yearly");
                case "Resume" -> UiQueries.setSchedulePaused(ext.dataSource(), "yearly", false);
                case "Pause and Resume" -> {
                    UiQueries.setSchedulePaused(ext.dataSource(), "yearly", true);
                    UiQueries.setSchedulePaused(ext.dataSource(), "yearly", false);
                }
                default -> throw new IllegalArgumentException(meanwhile);
            }

            // Paused again, it skips that time like any other that passed before the next resume
            assertThat(scheduler.fireDueOnce()).isEqualTo(meanwhile.equals("Pause and Resume") ? 0 : 1);
            assertThat(nextFires().get("yearly")).isEqualTo(next);
        }
    }

    private void resumeOverdueTwoYearsAgo(Statement st) throws SQLException {
        UiQueries.setSchedulePaused(ext.dataSource(), "yearly", true);
        st.execute("UPDATE varde.schedule SET next_fire_at = now() - interval '3 years'");
        UiQueries.setSchedulePaused(ext.dataSource(), "yearly", false);
        st.execute("UPDATE varde.schedule SET updated_at = now() - interval '2 years'");
    }
}
