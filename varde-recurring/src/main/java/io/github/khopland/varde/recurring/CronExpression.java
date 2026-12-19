package io.github.khopland.varde.recurring;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.Month;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneRules;
import java.util.BitSet;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * 5-field Vixie-compatible Unix cron expression parser ({@code minute hour dayOfMonth month dayOfWeek})
 * supporting wildcards, steps, ranges ({@code a-b}), and comma-separated lists.
 *
 * <p>Semantics:
 * <ul>
 *   <li>Day of week accepts {@code 0} or {@code 7} for Sunday through {@code 6} for Saturday.</li>
 *   <li>A day that no selected month has, such as {@code 0 0 31 2 *}, is rejected by {@link #parse}.</li>
 *   <li>When both {@code dayOfMonth} and {@code dayOfWeek} are restricted (neither is {@code *}),
 *       standard Vixie OR semantics apply (matches if either field matches).</li>
 *   <li>DST fall-back overlaps fire once at the earlier offset (never twice).</li>
 *   <li>DST spring-forward gaps fire once at the post-transition instant (Vixie behavior).</li>
 * </ul>
 */
public final class CronExpression {

    private final String expression;
    private final BitSet minutes;
    private final BitSet hours;
    private final BitSet daysOfMonth;
    private final BitSet months;
    private final BitSet daysOfWeek;
    private final boolean domWildcard;
    private final boolean dowWildcard;

    private CronExpression(
        String expression,
        BitSet minutes,
        BitSet hours,
        BitSet daysOfMonth,
        BitSet months,
        BitSet daysOfWeek,
        boolean domWildcard,
        boolean dowWildcard
    ) {
        this.expression = expression;
        this.minutes = minutes;
        this.hours = hours;
        this.daysOfMonth = daysOfMonth;
        this.months = months;
        this.daysOfWeek = daysOfWeek;
        this.domWildcard = domWildcard;
        this.dowWildcard = dowWildcard;
    }

    public static CronExpression parse(String expression) {
        Objects.requireNonNull(expression, "expression");
        String trimmed = expression.trim();
        String[] parts = trimmed.split("\\s+", -1);
        if (parts.length != 5) {
            throw new IllegalArgumentException("Expected 5-field cron expression (min hour dom month dow): " + expression);
        }
        BitSet mins = parseField(parts[0], 0, 59, false);
        BitSet hrs = parseField(parts[1], 0, 23, false);
        BitSet doms = parseField(parts[2], 1, 31, false);
        BitSet mons = parseField(parts[3], 1, 12, false);
        BitSet dows = parseField(parts[4], 0, 7, true);
        boolean domWildcard = "*".equals(parts[2]);
        boolean dowWildcard = "*".equals(parts[4]);
        // With a day of week as well, either field can match, so the date alone does not have to exist
        if (!domWildcard && dowWildcard && !anyDateExists(doms, mons)) {
            throw new IllegalArgumentException("Cron expression never matches: no selected month has day "
                + doms.nextSetBit(0) + ": " + expression);
        }
        return new CronExpression(trimmed, mins, hrs, doms, mons, dows, domWildcard, dowWildcard);
    }

    private static boolean anyDateExists(BitSet daysOfMonth, BitSet months) {
        int firstDay = daysOfMonth.nextSetBit(0);
        return months.stream().anyMatch(month -> firstDay <= Month.of(month).maxLength());
    }

    public String expression() {
        return expression;
    }

    /**
     * Two expressions are equal when they select the same minutes, hours, days of month, months and days of week,
     * and restrict the same day fields: {@code 0 0 * * 0} equals {@code 0 0 * * 7}, and spacing does not matter.
     */
    @Override
    public boolean equals(@Nullable Object o) {
        return this == o || (o instanceof CronExpression other
            && domWildcard == other.domWildcard
            && dowWildcard == other.dowWildcard
            && minutes.equals(other.minutes)
            && hours.equals(other.hours)
            && daysOfMonth.equals(other.daysOfMonth)
            && months.equals(other.months)
            && daysOfWeek.equals(other.daysOfWeek));
    }

    @Override
    public int hashCode() {
        return Objects.hash(minutes, hours, daysOfMonth, months, daysOfWeek, domWildcard, dowWildcard);
    }

    /** The expression as parsed, trimmed. */
    @Override
    public String toString() {
        return expression;
    }

    /** Returns the first instant strictly after {@code after} matching this cron expression in {@code zone}. */
    public Instant nextAfter(Instant after, ZoneId zone) {
        Objects.requireNonNull(after, "after");
        Objects.requireNonNull(zone, "zone");
        ZoneRules rules = zone.getRules();
        ZonedDateTime afterZdt = after.atZone(zone);
        // Start from the wall-clock minute following `after` (or `after`'s minute if sub-minute truncated)
        LocalDateTime cursor = afterZdt.toLocalDateTime().truncatedTo(ChronoUnit.MINUTES).plusMinutes(1);
        LocalDateTime limit = cursor.plusYears(8);

        while (cursor.isBefore(limit)) {
            if (!months.get(cursor.getMonthValue())) {
                cursor = cursor.plusMonths(1).withDayOfMonth(1).withHour(0).withMinute(0);
                continue;
            }
            if (!matchesDay(cursor)) {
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

            Instant resolved = resolveWallClock(cursor, rules);
            if (resolved.isAfter(after)) {
                return resolved;
            }
            // During DST fall-back overlap, the canonical (earlier-offset) firing already passed -> advance
            cursor = cursor.plusMinutes(1);
        }
        throw new IllegalStateException("No matching execution time within 8 years for cron: " + expression);
    }

    private boolean matchesDay(LocalDateTime dt) {
        int dom = dt.getDayOfMonth();
        int dow = dt.getDayOfWeek().getValue() % 7; // Sunday=0 .. Saturday=6
        if (domWildcard && dowWildcard) {
            return true;
        }
        if (domWildcard) {
            return daysOfWeek.get(dow);
        }
        if (dowWildcard) {
            return daysOfMonth.get(dom);
        }
        // Standard Vixie cron OR when both DOM and DOW are restricted
        return daysOfMonth.get(dom) || daysOfWeek.get(dow);
    }

    /**
     * Resolves a local wall-clock time to its single canonical firing {@link Instant}:
     * <ul>
     *   <li>Normal time: exact offset.</li>
     *   <li>DST fall-back overlap: earlier offset (fires once, never twice).</li>
     *   <li>DST spring-forward gap: post-transition instant (Vixie behavior).</li>
     * </ul>
     */
    private static Instant resolveWallClock(LocalDateTime local, ZoneRules rules) {
        List<ZoneOffset> offsets = rules.getValidOffsets(local);
        if (!offsets.isEmpty()) {
            // Single offset (normal) or earlier offset (index 0 on fall-back overlap)
            return local.toInstant(offsets.getFirst());
        }
        // Spring-forward gap: fire at the transition instant
        ZoneOffsetTransition trans = rules.getTransition(local);
        if (trans != null) {
            return trans.getInstant();
        }
        return local.atZone(ZoneId.ofOffset("UTC", rules.getOffset(local))).toInstant();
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
                step = parseInt(token.substring(slash + 1), token);
                if (step <= 0 || step > max) {
                    throw new IllegalArgumentException("Cron step must be in [1," + max + "] in: " + token);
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
                    start = parseInt(rangePart.substring(0, dash), token);
                    end = parseInt(rangePart.substring(dash + 1), token);
                } else {
                    start = parseInt(rangePart, token);
                    if (slash >= 0) {
                        // A step runs to the end of the week, so Sunday written as 7 has to count as 0 here
                        start = normalizeSunday && start == 7 ? 0 : start;
                        end = normalizeSunday ? 6 : max;
                    } else {
                        end = start;
                    }
                }
            }

            if (start < min || end > max || start > end) {
                throw new IllegalArgumentException("Cron value out of range [" + min + "," + max + "]: " + token);
            }
            for (long v = start; v <= end; v += step) {
                int iv = (int) v;
                set.set(normalizeSunday && iv == 7 ? 0 : iv);
            }
        }
        if (set.isEmpty()) {
            throw new IllegalArgumentException("Cron field matched no values: " + field);
        }
        return set;
    }

    private static int parseInt(String raw, String token) {
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid numeric value in cron token: " + token, e);
        }
    }
}
