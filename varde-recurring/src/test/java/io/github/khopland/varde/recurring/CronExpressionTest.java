package io.github.khopland.varde.recurring;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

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

    private static Instant next(String expression) {
        return CronExpression.parse(expression).nextAfter(SATURDAY, ZoneOffset.UTC);
    }
}
