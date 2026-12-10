package io.github.khopland.varde.recurring;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.BitSet;
import java.util.Objects;

/**
 * Lightweight 5-field Unix cron expression parser ({@code minute hour dayOfMonth month dayOfWeek})
 * supporting wildcards, steps, ranges ({@code a-b}), and comma-separated lists.
 * Day of week accepts {@code 0} or {@code 7} for Sunday through {@code 6} for Saturday.
 */
public final class CronExpression {

    private final String expression;
    private final BitSet minutes;
    private final BitSet hours;
    private final BitSet daysOfMonth;
    private final BitSet months;
    private final BitSet daysOfWeek;

    private CronExpression(
        String expression,
        BitSet minutes,
        BitSet hours,
        BitSet daysOfMonth,
        BitSet months,
        BitSet daysOfWeek
    ) {
        this.expression = expression;
        this.minutes = minutes;
        this.hours = hours;
        this.daysOfMonth = daysOfMonth;
        this.months = months;
        this.daysOfWeek = daysOfWeek;
    }

    public static CronExpression parse(String expression) {
        Objects.requireNonNull(expression, "expression");
        String[] parts = expression.trim().split("\\s+", -1);
        if (parts.length != 5) {
            throw new IllegalArgumentException("Expected 5-field cron expression (min hour dom month dow): " + expression);
        }
        BitSet mins = parseField(parts[0], 0, 59, false);
        BitSet hrs = parseField(parts[1], 0, 23, false);
        BitSet doms = parseField(parts[2], 1, 31, false);
        BitSet mons = parseField(parts[3], 1, 12, false);
        BitSet dows = parseField(parts[4], 0, 7, true);
        return new CronExpression(expression.trim(), mins, hrs, doms, mons, dows);
    }

    public String expression() {
        return expression;
    }

    /** Returns the first instant strictly after {@code after} matching this cron expression in {@code zone}. */
    public Instant nextAfter(Instant after, ZoneId zone) {
        Objects.requireNonNull(after, "after");
        Objects.requireNonNull(zone, "zone");
        ZonedDateTime cursor = after.atZone(zone).truncatedTo(ChronoUnit.MINUTES).plusMinutes(1);
        ZonedDateTime limit = cursor.plusYears(4);

        while (cursor.isBefore(limit)) {
            if (!months.get(cursor.getMonthValue())) {
                cursor = cursor.plusMonths(1).withDayOfMonth(1).withHour(0).withMinute(0);
                continue;
            }
            int dow = cursor.getDayOfWeek().getValue() % 7; // Sunday=0 .. Saturday=6
            if (!daysOfMonth.get(cursor.getDayOfMonth()) || !daysOfWeek.get(dow)) {
                cursor = cursor.plusDays(1).withHour(0).withMinute(0);
                continue;
            }
            if (!hours.get(cursor.getHour())) {
                cursor = cursor.plusHours(1).withMinute(0);
                continue;
            }
            if (!minutes.get(cursor.getMinute())) {
                cursor = cursor.plusMinutes(1);
                continue;
            }
            return cursor.toInstant();
        }
        throw new IllegalStateException("No matching execution time within 4 years for cron: " + expression);
    }

    private static BitSet parseField(String field, int min, int max, boolean normalizeSunday) {
        BitSet set = new BitSet(max + 1);
        for (String token : field.split(",", -1)) {
            if (token.isEmpty()) {
                throw new IllegalArgumentException("Empty cron token in field: " + field);
            }
            int step = 1;
            String rangePart = token;
            int slash = token.indexOf('/');
            if (slash >= 0) {
                rangePart = token.substring(0, slash);
                step = Integer.parseInt(token.substring(slash + 1));
                if (step <= 0) {
                    throw new IllegalArgumentException("Cron step must be > 0 in: " + token);
                }
            }

            int start;
            int end;
            if ("*".equals(rangePart)) {
                start = min;
                end = normalizeSunday ? 6 : max;
            } else {
                int dash = rangePart.indexOf('-');
                if (dash >= 0) {
                    start = Integer.parseInt(rangePart.substring(0, dash));
                    end = Integer.parseInt(rangePart.substring(dash + 1));
                } else {
                    start = Integer.parseInt(rangePart);
                    end = slash >= 0 ? (normalizeSunday ? 6 : max) : start;
                }
            }

            if (start < min || end > max || start > end) {
                throw new IllegalArgumentException("Cron value out of range [" + min + "," + max + "]: " + token);
            }
            for (int v = start; v <= end; v += step) {
                set.set(normalizeSunday && v == 7 ? 0 : v);
            }
        }
        if (set.isEmpty()) {
            throw new IllegalArgumentException("Cron field matched no values: " + field);
        }
        return set;
    }
}
