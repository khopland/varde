package io.github.khopland.varde.feed.web;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.jspecify.annotations.Nullable;

/**
 * The dates feeds write, read leniently: RFC 3339 (Atom, JSON Feed, Dublin Core) and RFC 822
 * (RSS), with the variations found in the wild.
 */
final class FeedDates {

    private static final Pattern RFC_822 = Pattern.compile(
        "(?:[A-Za-z]{2,9},?\\s*)?(\\d{1,2})\\s+([A-Za-z]{3})[A-Za-z]*\\.?\\s+(\\d{2,4})\\s+(\\d{1,2}):(\\d{2})(?::(\\d{2}))?(?:\\.\\d+)?\\s*(\\S+)?");
    private static final Map<String, Integer> MONTHS = Map.ofEntries(Map.entry("jan", 1), Map.entry("feb", 2), Map.entry("mar", 3),
        Map.entry("apr", 4), Map.entry("may", 5), Map.entry("jun", 6), Map.entry("jul", 7), Map.entry("aug", 8), Map.entry("sep", 9),
        Map.entry("oct", 10), Map.entry("nov", 11), Map.entry("dec", 12));
    private static final Map<String, Integer> ZONES = Map.ofEntries(Map.entry("UT", 0), Map.entry("UTC", 0), Map.entry("GMT", 0),
        Map.entry("Z", 0), Map.entry("EST", -5), Map.entry("EDT", -4), Map.entry("CST", -6), Map.entry("CDT", -5), Map.entry("MST", -7),
        Map.entry("MDT", -6), Map.entry("PST", -8), Map.entry("PDT", -7));
    private static final Pattern OFFSET = Pattern.compile("([+-])(\\d{2}):?(\\d{2})");

    private FeedDates() {
    }

    /** A date in either form, or null if it is neither. */
    static @Nullable Instant parse(@Nullable String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        String date = text.strip();
        Instant instant = rfc3339(date);
        return instant != null ? instant : rfc822(date);
    }

    /** {@code 2026-12-06T10:15:30Z}, {@code 2026-12-06T10:15:30.5+01:00}, a space for the {@code T}, or a date alone (midnight UTC). */
    static @Nullable Instant rfc3339(String text) {
        String date = text.toUpperCase(Locale.ROOT);
        if (date.length() > 10 && date.charAt(10) == ' ') {
            date = date.substring(0, 10) + 'T' + date.substring(11);
        }
        try {
            return OffsetDateTime.parse(date, DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant();
        } catch (DateTimeException e) {
            // Not with an offset.
        }
        try {
            return LocalDateTime.parse(date, DateTimeFormatter.ISO_LOCAL_DATE_TIME).toInstant(ZoneOffset.UTC);
        } catch (DateTimeException e) {
            // Not a local date and time.
        }
        try {
            return LocalDate.parse(date, DateTimeFormatter.ISO_LOCAL_DATE).atStartOfDay(ZoneOffset.UTC).toInstant();
        } catch (DateTimeException e) {
            return null;
        }
    }

    /** {@code Sat, 06 Dec 2026 10:15:30 GMT}, without the day, with two-digit years, named zones or none (UTC). */
    static @Nullable Instant rfc822(String text) {
        Matcher matcher = RFC_822.matcher(text);
        if (!matcher.matches()) {
            return null;
        }
        Integer month = MONTHS.get(matcher.group(2).toLowerCase(Locale.ROOT));
        if (month == null) {
            return null;
        }
        int year = Integer.parseInt(matcher.group(3));
        if (matcher.group(3).length() == 2) {
            year += year < 50 ? 2000 : 1900;
        }
        String seconds = matcher.group(6);
        ZoneOffset offset = offset(matcher.group(7));
        if (offset == null) {
            return null;
        }
        try {
            return LocalDateTime.of(year, month, Integer.parseInt(matcher.group(1)), Integer.parseInt(matcher.group(4)),
                Integer.parseInt(matcher.group(5)), seconds == null ? 0 : Integer.parseInt(seconds)).toInstant(offset);
        } catch (DateTimeException e) {
            return null;
        }
    }

    private static @Nullable ZoneOffset offset(@Nullable String zone) {
        if (zone == null) {
            return ZoneOffset.UTC;
        }
        Integer hours = ZONES.get(zone.toUpperCase(Locale.ROOT));
        if (hours != null) {
            return ZoneOffset.ofHours(hours);
        }
        Matcher matcher = OFFSET.matcher(zone);
        if (!matcher.matches()) {
            return null;
        }
        int sign = matcher.group(1).equals("-") ? -1 : 1;
        try {
            return ZoneOffset.ofHoursMinutes(sign * Integer.parseInt(matcher.group(2)), sign * Integer.parseInt(matcher.group(3)));
        } catch (DateTimeException e) {
            return null;
        }
    }
}
