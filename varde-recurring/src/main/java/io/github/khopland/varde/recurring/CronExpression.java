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
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * 5-field Vixie-compatible Unix cron expression parser ({@code minute hour dayOfMonth month dayOfWeek})
 * supporting wildcards, steps, ranges ({@code a-b}), comma-separated lists, names of months and days ({@code JAN},
 * {@code MON-FRI}) and the nicknames {@code @hourly}, {@code @daily}, {@code @midnight}, {@code @weekly},
 * {@code @monthly}, {@code @yearly} and {@code @annually}.
 *
 * <p>Semantics:
 * <ul>
 *   <li>Day of week accepts {@code 0} or {@code 7} for Sunday through {@code 6} for Saturday.</li>
 *   <li>A day that no selected month has, such as {@code 0 0 31 2 *}, is rejected by {@link #parse}.</li>
 *   <li>When both {@code dayOfMonth} and {@code dayOfWeek} are restricted (neither starts with {@code *}),
 *       standard Vixie OR semantics apply (matches if either field matches). Otherwise both must match, so
 *       {@code 0 0 *}{@code /2 * 1} fires on the Mondays that are odd days of the month.</li>
 *   <li>When the clocks go back, an expression whose minute or hour starts with {@code *}, such as
 *       {@code *}{@code /15 * * * *}, goes on through the repeated hour. One with a fixed time, such as
 *       {@code 30 2 * * *}, fires once, the first time that the clock shows it (Vixie behavior).</li>
 *   <li>DST spring-forward gaps fire once at the post-transition instant (Vixie behavior).</li>
 * </ul>
 */
public final class CronExpression {

    private static final Map<String, String> NICKNAMES = Map.of("@hourly", "0 * * * *", "@daily", "0 0 * * *",
        "@midnight", "0 0 * * *", "@weekly", "0 0 * * 0", "@monthly", "0 0 1 * *", "@yearly", "0 0 1 1 *",
        "@annually", "0 0 1 1 *");
    private static final List<String> MONTHS =
        List.of("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC");
    private static final List<String> DAYS = List.of("SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT");

    /** A 29 February on a given day of the week can be this far away. */
    private static final int LIMIT_YEARS = 40;

    private final String expression;
    private final BitSet minutes;
    private final BitSet hours;
    private final BitSet daysOfMonth;
    private final BitSet months;
    private final BitSet daysOfWeek;
    private final boolean domWildcard;
    private final boolean dowWildcard;
    /** Whether it fires both times when the clock shows an hour twice. */
    private final boolean repeats;

    private CronExpression(
        String expression,
        BitSet minutes,
        BitSet hours,
        BitSet daysOfMonth,
        BitSet months,
        BitSet daysOfWeek,
        boolean domWildcard,
        boolean dowWildcard,
        boolean repeats
    ) {
        this.expression = expression;
        this.minutes = minutes;
        this.hours = hours;
        this.daysOfMonth = daysOfMonth;
        this.months = months;
        this.daysOfWeek = daysOfWeek;
        this.domWildcard = domWildcard;
        this.dowWildcard = dowWildcard;
        this.repeats = repeats;
    }

    /**
     * Parses a 5-field Vixie-compatible cron expression (or one of the standard {@code @hourly}..{@code @annually}
     * nicknames).
     *
     * @throws IllegalArgumentException if the expression is malformed or never matches any calendar date
     */
    public static CronExpression parse(String expression) {
        Objects.requireNonNull(expression, "expression");
        String trimmed = expression.trim();
        String[] parts = NICKNAMES.getOrDefault(trimmed.toLowerCase(Locale.ROOT), trimmed).split("\\s+", -1);
        if (parts.length != 5) {
            throw new IllegalArgumentException("Expected 5-field cron expression (min hour dom month dow): " + expression
                + (parts.length == 6 ? " (it has 6 fields: leave out the seconds in front, which don't exist here)" : ""));
        }
        if (trimmed.contains("?")) {
            throw new IllegalArgumentException("Write * instead of ? in the cron expression: " + expression);
        }
        BitSet mins = parseField(parts[0], 0, 59, List.of());
        BitSet hrs = parseField(parts[1], 0, 23, List.of());
        BitSet doms = parseField(parts[2], 1, 31, List.of());
        BitSet mons = parseField(parts[3], 1, 12, MONTHS);
        BitSet dows = parseField(parts[4], 0, 7, DAYS);
        boolean domWildcard = parts[2].startsWith("*");
        boolean dowWildcard = parts[4].startsWith("*");
        // With a day of week as well, either field can match, so the date alone does not have to exist
        if (!domWildcard && dowWildcard && !anyDateExists(doms, mons)) {
            throw new IllegalArgumentException("Cron expression never matches: no selected month has day "
                + doms.nextSetBit(0) + ": " + expression);
        }
        boolean repeats = parts[0].startsWith("*") || parts[1].startsWith("*");
        return new CronExpression(trimmed, mins, hrs, doms, mons, dows, domWildcard, dowWildcard, repeats);
    }

    private static boolean anyDateExists(BitSet daysOfMonth, BitSet months) {
        int firstDay = daysOfMonth.nextSetBit(0);
        return months.stream().anyMatch(month -> firstDay <= Month.of(month).maxLength());
    }

    /** Returns the trimmed cron expression string as passed to {@link #parse(String)}. */
    public String expression() {
        return expression;
    }

    /**
     * Two expressions are equal when they select the same minutes, hours, days of month, months and days of week,
     * restrict the same day fields and treat a repeated hour alike: {@code 0 0 * * 0} equals {@code 0 0 * * 7}, and
     * spacing does not matter.
     */
    @Override
    public boolean equals(@Nullable Object o) {
        return this == o || (o instanceof CronExpression other
            && domWildcard == other.domWildcard
            && dowWildcard == other.dowWildcard
            && repeats == other.repeats
            && minutes.equals(other.minutes)
            && hours.equals(other.hours)
            && daysOfMonth.equals(other.daysOfMonth)
            && months.equals(other.months)
            && daysOfWeek.equals(other.daysOfWeek));
    }

    @Override
    public int hashCode() {
        return Objects.hash(minutes, hours, daysOfMonth, months, daysOfWeek, domWildcard, dowWildcard, repeats);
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
        Instant next = nextOnce(after, zone, rules);
        Instant repeated = repeats ? nextRepeated(after, next, rules) : null;
        return repeated != null ? repeated : next;
    }

    /**
     * Returns the first date-time strictly after {@code after} matching this cron expression, in {@code after}'s
     * {@link ZoneId}.
     */
    public ZonedDateTime nextAfter(ZonedDateTime after) {
        Objects.requireNonNull(after, "after");
        return nextAfter(after.toInstant(), after.getZone()).atZone(after.getZone());
    }

    /** The first match between {@code after} and {@code before} in an hour that the clock showed for the second time. */
    private @Nullable Instant nextRepeated(Instant after, Instant before, ZoneRules rules) {
        // The hour may have begun before `after`, or begin at any change of the clock until `before`
        ZoneOffsetTransition change = rules.previousTransition(after.plusNanos(1));
        if (change == null) {
            change = rules.nextTransition(after);
        }
        for (; change != null && change.getInstant().isBefore(before); change = rules.nextTransition(change.getInstant())) {
            Instant match = change.isOverlap() ? firstRepeated(after, change) : null;
            if (match != null) {
                return match;
            }
        }
        return null;
    }

    private @Nullable Instant firstRepeated(Instant after, ZoneOffsetTransition change) {
        ZoneOffset offset = change.getOffsetAfter();
        LocalDateTime from = change.getInstant().isAfter(after) ? change.getDateTimeAfter()
            : LocalDateTime.ofInstant(after, offset).truncatedTo(ChronoUnit.MINUTES).plusMinutes(1);
        for (LocalDateTime time = from; time.isBefore(change.getDateTimeBefore()); time = time.plusMinutes(1)) {
            if (months.get(time.getMonthValue()) && matchesDay(time) && hours.get(time.getHour()) && minutes.get(time.getMinute())) {
                return time.toInstant(offset);
            }
        }
        return null;
    }

    /** The next match if the clock never showed an hour twice: a time in such an hour counts the first time only. */
    private Instant nextOnce(Instant after, ZoneId zone, ZoneRules rules) {
        ZonedDateTime afterZdt = after.atZone(zone);
        // Start from the wall-clock minute following `after` (or `after`'s minute if sub-minute truncated)
        LocalDateTime cursor = afterZdt.toLocalDateTime().truncatedTo(ChronoUnit.MINUTES).plusMinutes(1);
        LocalDateTime limit = cursor.plusYears(LIMIT_YEARS);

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
            // The first time that the clock showed it has passed
            cursor = cursor.plusMinutes(1);
        }
        throw new IllegalStateException("No matching execution time within " + LIMIT_YEARS + " years for cron: " + expression);
    }

    private boolean matchesDay(LocalDateTime dt) {
        int dom = dt.getDayOfMonth();
        int dow = dt.getDayOfWeek().getValue() % 7; // Sunday=0 .. Saturday=6
        // Standard Vixie cron OR when both DOM and DOW are restricted
        return (domWildcard || dowWildcard)
            ? (daysOfMonth.get(dom) && daysOfWeek.get(dow))
            : (daysOfMonth.get(dom) || daysOfWeek.get(dow));
    }

    /**
     * Resolves a local wall-clock time to its single canonical firing {@link Instant}:
     * <ul>
     *   <li>Normal time: exact offset.</li>
     *   <li>DST fall-back overlap: earlier offset.</li>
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

    private static BitSet parseField(String field, int min, int max, List<String> names) {
        boolean normalizeSunday = max == 7;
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
                    start = parseValue(rangePart.substring(0, dash), token, min, names);
                    end = parseValue(rangePart.substring(dash + 1), token, min, names);
                    if (start > 0 && rangePart.substring(dash + 1).equalsIgnoreCase("SUN")) {
                        end = 7; // as in SAT-SUN
                    }
                } else {
                    start = parseValue(rangePart, token, min, names);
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

    private static int parseValue(String raw, String token, int min, List<String> names) {
        int name = names.indexOf(raw.toUpperCase(Locale.ROOT));
        return name >= 0 ? min + name : parseInt(raw, token);
    }

    private static int parseInt(String raw, String token) {
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid value in cron token: " + token, e);
        }
    }
}
