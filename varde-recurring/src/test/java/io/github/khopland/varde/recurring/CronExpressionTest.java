package io.github.khopland.varde.recurring;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.TypeRef;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CronExpressionTest {

    /** 2026-12-13 is a Sunday. */
    private static final Instant SATURDAY = Instant.parse("2026-12-12T12:00:00Z");

    @ParameterizedTest
    @CsvSource({
        "'0 0 * * 7/2', '13,15,17,19,20'",
        "'0 0 * * 0/2', '13,15,17,19,20'",
        "'0 0 * * 7/3', '13,16,19,20,23'",
        "'0 0 * * 7',   '13,20,27'",
        "'0 0 * * 5-7', '13,18,19,20,25'",
    })
    void sundayIsZeroOrSeven(String expression, String expectedDays) {
        CronExpression cron = CronExpression.parse(expression);
        List<String> days = new ArrayList<>();
        Instant at = SATURDAY;
        for (int i = 0; i < expectedDays.split(",", -1).length; i++) {
            at = cron.nextAfter(at, ZoneOffset.UTC);
            days.add(String.valueOf(at.atZone(ZoneOffset.UTC).getDayOfMonth()));
        }
        assertThat(String.join(",", days)).isEqualTo(expectedDays);
    }

    @ParameterizedTest
    @ValueSource(strings = {"0 0 31 2 *", "0 0 30 2 *", "0 0 31 4 *", "0 0 30-31 2 *", "0 0 31 2,4,6,9,11 *"})
    void aDateThatNeverExistsIsRejectedWhenParsed(String expression) {
        assertThatThrownBy(() -> CronExpression.parse(expression))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("never matches");
    }

    @Test
    void aDateThatExistsInSomeSelectedMonthOrYearIsAccepted() {
        assertThat(next("0 0 29 2 *")).isEqualTo(Instant.parse("2028-02-29T00:00:00Z"));
        assertThat(next("0 0 31 2,3 *")).isEqualTo(Instant.parse("2027-03-31T00:00:00Z"));
        assertThat(next("0 0 28-31 2 *")).isEqualTo(Instant.parse("2027-02-28T00:00:00Z"));
        // With both day fields set either may match, so this is every Monday in February
        assertThat(next("0 0 31 2 1")).isEqualTo(Instant.parse("2027-02-01T00:00:00Z"));
    }

    @Test
    void expressionsSelectingTheSameTimesAreEqual() {
        CronExpression daily = CronExpression.parse("0 0 * * *");
        assertThat(daily).isEqualTo(CronExpression.parse("  0   0 * * * "))
            .hasSameHashCodeAs(CronExpression.parse("0 0 * * *"))
            .hasToString("0 0 * * *");
        assertThat(CronExpression.parse("0 0 * * 0")).isEqualTo(CronExpression.parse("0 0 * * 7"))
            .hasSameHashCodeAs(CronExpression.parse("0 0 * * 7"));
        assertThat(CronExpression.parse("0,30 * * * *")).isEqualTo(CronExpression.parse("*/30 * * * *"));

        assertThat(daily).isNotEqualTo(CronExpression.parse("0 1 * * *"));
        // Restricting both day fields matches either one, so it is not the same as restricting one
        assertThat(CronExpression.parse("0 0 1 * 1")).isNotEqualTo(CronExpression.parse("0 0 1 * *"));
        assertThat(CronExpression.parse("0 0 1-31 * 1")).isNotEqualTo(CronExpression.parse("0 0 * * 1"));
    }

    @Test
    void recurringSchedulesWithTheSameCronAreEqual() {
        assertThat(RecurringSchedule.class.isRecord()).isFalse();
        assertThat(java.lang.reflect.Modifier.isFinal(RecurringSchedule.class.getModifiers())).isTrue();
        assertThat(RecurringSchedule.class.getConstructors()).isEmpty();

        RecurringSchedule<String> first = new RecurringSchedule<>(
            "nightly", "reports", TypeRef.of(String.class), "nightly", "p", Map.of("a", "b"),
            CronExpression.parse("0 3 * * *"), null, ZoneId.of("Europe/Oslo"));
        RecurringSchedule<String> second = new RecurringSchedule<>(
            "nightly", "reports", TypeRef.of(String.class), "nightly", "p", Map.of("a", "b"),
            CronExpression.parse("0 3 * * *"), null, ZoneId.of("Europe/Oslo"));
        assertThat(first).isEqualTo(second).hasSameHashCodeAs(second);
        assertThat(first.toString()).contains("cron=0 3 * * *");

        RecurringSchedule<String> other = new RecurringSchedule<>(
            "nightly", "reports", TypeRef.of(String.class), "nightly", "p", Map.of("a", "b"),
            CronExpression.parse("0 4 * * *"), null, ZoneId.of("Europe/Oslo"));
        assertThat(first).isNotEqualTo(other);
    }

    /** On 25 October 2026 the clock in Oslo goes from 03:00 back to 02:00, at 01:00 UTC. */
    @ParameterizedTest
    @CsvSource({
        "'*/15 * * * *', 2026-10-25T00:45:00Z, 2026-10-25T01:00:00Z 2026-10-25T01:15:00Z 2026-10-25T01:30:00Z 2026-10-25T01:45:00Z 2026-10-25T02:00:00Z",
        "'*/15 * * * *', 2026-10-25T01:29:59Z, 2026-10-25T01:30:00Z",
        "'0 * * * *',    2026-10-24T23:30:00Z, 2026-10-25T00:00:00Z 2026-10-25T01:00:00Z 2026-10-25T02:00:00Z",
        "'*/30 2 * * *', 2026-10-24T22:00:00Z, 2026-10-25T00:00:00Z 2026-10-25T00:30:00Z 2026-10-25T01:00:00Z 2026-10-25T01:30:00Z 2026-10-26T01:00:00Z",
        "'30 2 * * *',   2026-10-24T22:00:00Z, 2026-10-25T00:30:00Z 2026-10-26T01:30:00Z",
        "'30 2 * * *',   2026-10-25T01:10:00Z, 2026-10-26T01:30:00Z",
        "'0 * * * 1',    2026-10-25T00:00:00Z, 2026-10-25T23:00:00Z",
    })
    void frequentSchedulesGoOnWhenTheClocksGoBackAndFixedTimesFireOnce(String expression, Instant after, String fires) {
        Instant last = after;
        List<Instant> next = new ArrayList<>();
        for (int i = fires.split(" ").length; i > 0; i--) {
            last = CronExpression.parse(expression).nextAfter(last, ZoneId.of("Europe/Oslo"));
            next.add(last);
        }
        assertThat(next).isEqualTo(Arrays.stream(fires.split(" ")).map(Instant::parse).toList());
    }

    private static Instant next(String expression) {
        return CronExpression.parse(expression).nextAfter(SATURDAY, ZoneOffset.UTC);
    }

    @Test
    void readsNamesOfMonthsAndDays() {
        assertThat(CronExpression.parse("0 7 * jan,JUL MON-FRI")).isEqualTo(CronExpression.parse("0 7 * 1,7 1-5"));
        assertThat(CronExpression.parse("0 7 * * sat-sun")).isEqualTo(CronExpression.parse("0 7 * * 0,6"));
        assertThat(CronExpression.parse("0 7 * * SUN-TUE")).isEqualTo(CronExpression.parse("0 7 * * 0-2"));
        assertThatThrownBy(() -> CronExpression.parse("0 MON * * *")).hasMessageContaining("MON");
        assertThatThrownBy(() -> CronExpression.parse("0 7 * * MONDAY")).hasMessageContaining("MONDAY");
    }

    @Test
    void readsNicknames() {
        assertThat(CronExpression.parse("@hourly")).isEqualTo(CronExpression.parse("0 * * * *"));
        assertThat(CronExpression.parse("@daily")).isEqualTo(CronExpression.parse("0 0 * * *"));
        assertThat(CronExpression.parse("@midnight")).isEqualTo(CronExpression.parse("0 0 * * *"));
        assertThat(CronExpression.parse("@weekly")).isEqualTo(CronExpression.parse("0 0 * * 0"));
        assertThat(CronExpression.parse("@monthly")).isEqualTo(CronExpression.parse("0 0 1 * *"));
        assertThat(CronExpression.parse("@yearly")).isEqualTo(CronExpression.parse("0 0 1 1 *"));
        assertThatThrownBy(() -> CronExpression.parse("@reboot")).hasMessageContaining("@reboot");
    }

    @Test
    void saysHowToWriteAnExpressionWithSeconds() {
        assertThatThrownBy(() -> CronExpression.parse("0 0 7 * * 1")).hasMessageContaining("seconds");
        assertThatThrownBy(() -> CronExpression.parse("0 7 ? * 1")).hasMessageContaining("Write * instead of ?");
    }

    @Test
    void aStarWithAStepIsNoRestrictionOfTheDay() {
        // As in Vixie cron: odd days of the month that are Mondays
        CronExpression cron = CronExpression.parse("0 0 */2 * 1");
        assertThat(cron.nextAfter(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC))
            .isEqualTo(Instant.parse("2026-01-05T00:00:00Z"));
        assertThat(cron.nextAfter(Instant.parse("2026-01-05T00:00:00Z"), ZoneOffset.UTC))
            .isEqualTo(Instant.parse("2026-01-19T00:00:00Z"));
    }

    @Test
    void repeatsAnHourAlsoWhenTheNextMatchIsFarAway() {
        ZoneId oslo = ZoneId.of("Europe/Oslo");
        CronExpression cron = CronExpression.parse("*/30 2 25 10 *"); // 2026-10-25: 02:30 at +2, then 02:00 at +1
        Instant second = Instant.parse("2026-10-25T00:30:00Z");
        assertThat(cron.nextAfter(second, oslo)).isEqualTo(Instant.parse("2026-10-25T01:00:00Z"));
        assertThat(cron.nextAfter(Instant.parse("2026-10-25T01:30:00Z"), oslo)).isEqualTo(Instant.parse("2027-10-25T00:00:00Z"));
    }

    @Test
    void nextAfterZonedDateTimePreservesZoneAndDstSemantics() {
        ZoneId oslo = ZoneId.of("Europe/Oslo");

        // Regular weekday rollover
        CronExpression weekday = CronExpression.parse("30 6 * * MON-FRI");
        ZonedDateTime friday = ZonedDateTime.of(2026, 12, 11, 6, 30, 0, 0, oslo);
        assertThat(weekday.nextAfter(friday)).isEqualTo(ZonedDateTime.of(2026, 12, 14, 6, 30, 0, 0, oslo));

        // DST fall-back overlap: fixed time fires once (earlier offset), then jumps to next day
        CronExpression fixed = CronExpression.parse("30 2 * * *");
        ZonedDateTime beforeOverlap = ZonedDateTime.of(2026, 10, 25, 1, 59, 0, 0, oslo);
        ZonedDateTime first = fixed.nextAfter(beforeOverlap);
        assertThat(first).isEqualTo(ZonedDateTime.of(2026, 10, 25, 2, 30, 0, 0, oslo).withEarlierOffsetAtOverlap());
        assertThat(fixed.nextAfter(first)).isEqualTo(ZonedDateTime.of(2026, 10, 26, 2, 30, 0, 0, oslo));

        // DST fall-back overlap: wildcard minute/hour continues through both hours
        CronExpression everyThirty = CronExpression.parse("*/30 * * * *");
        ZonedDateTime earlierTwoThirty = ZonedDateTime.of(2026, 10, 25, 2, 30, 0, 0, oslo).withEarlierOffsetAtOverlap();
        assertThat(everyThirty.nextAfter(earlierTwoThirty))
            .isEqualTo(ZonedDateTime.of(2026, 10, 25, 2, 0, 0, 0, oslo).withLaterOffsetAtOverlap());

        // DST spring-forward gap: fires once at post-transition instant
        ZonedDateTime beforeGap = ZonedDateTime.of(2026, 3, 29, 1, 59, 0, 0, oslo);
        assertThat(fixed.nextAfter(beforeGap)).isEqualTo(ZonedDateTime.of(2026, 3, 29, 3, 0, 0, 0, oslo));

        assertThatThrownBy(() -> fixed.nextAfter(null)).isInstanceOf(NullPointerException.class);
    }
}
