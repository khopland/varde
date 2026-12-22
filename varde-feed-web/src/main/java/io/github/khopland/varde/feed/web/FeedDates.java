package io.github.khopland.varde.feed.web;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.jspecify.annotations.Nullable;

/**
 * The dates feeds write, read leniently: RFC 3339 (Atom, JSON Feed, Dublin Core) and RFC 822
 * (RSS), with the variations found in the wild.
 */
final class FeedDates {

    /** {@code 2026-12-06T10:15:30Z}, {@code 2026-12-06T10:15:30.5+01:00}, a space for the {@code T}, without an offset, or a date alone. */
    private static final DateTimeFormatter RFC_3339 = new DateTimeFormatterBuilder().parseCaseInsensitive()
        .append(DateTimeFormatter.ISO_LOCAL_DATE).appendPattern("['T'][' ']")
        .optionalStart().append(DateTimeFormatter.ISO_LOCAL_TIME).optionalStart().appendOffsetId().toFormatter(Locale.ROOT);
    /** {@code Sat, 06 Dec 2026 10:15:30 GMT}, without the day, with two-digit years, named zones or none. */
    private static final Pattern RFC_822 = Pattern.compile(
        "(?:[A-Za-z]{2,9},?\\s*)?(\\d{1,2})\\s+([A-Za-z]{3})[A-Za-z]*\\.?\\s+(\\d{2,4})\\s+(\\d{1,2}):(\\d{2})(?::(\\d{2}))?(?:\\.\\d+)?\\s*(\\S+)?");
    private static final String MONTHS = "janfebmaraprmayjunjulaugsepoctnovdec";

    private FeedDates() {}

    /** A date in either form, in UTC if it doesn't say, or null if it is neither. */
    static @Nullable Instant parse(@Nullable String text) {
        if (text == null) {
            return null;
        }
        try {
            Matcher rfc822 = RFC_822.matcher(text.strip());
            return rfc822.matches() ? rfc822(rfc822) : rfc3339(text.strip());
        } catch (DateTimeException e) {
            return null;
        }
    }

    private static Instant rfc3339(String text) {
        return switch (RFC_3339.parseBest(text, OffsetDateTime::from, LocalDateTime::from, LocalDate::from)) {
            case OffsetDateTime time -> time.toInstant();
            case LocalDateTime time -> time.toInstant(ZoneOffset.UTC);
            case LocalDate date -> date.atStartOfDay(ZoneOffset.UTC).toInstant();
            default -> throw new DateTimeException(text);
        };
    }

    private static @Nullable Instant rfc822(Matcher date) {
        int month = MONTHS.indexOf(date.group(2).toLowerCase(Locale.ROOT));
        int year = Integer.parseInt(date.group(3));
        return month % 3 != 0 ? null : LocalDateTime.of(year >= 100 ? year : year < 50 ? year + 2000 : year + 1900, month / 3 + 1,
            Integer.parseInt(date.group(1)), Integer.parseInt(date.group(4)), Integer.parseInt(date.group(5)),
            Integer.parseInt(Objects.requireNonNullElse(date.group(6), "0"))).toInstant(offset(Objects.requireNonNullElse(date.group(7), "Z")));
    }

    private static ZoneOffset offset(String zone) {
        return switch (zone.toUpperCase(Locale.ROOT)) {
            case "UT", "UTC", "GMT" -> ZoneOffset.UTC;
            case "EDT" -> ZoneOffset.ofHours(-4);
            case "EST", "CDT" -> ZoneOffset.ofHours(-5);
            case "CST", "MDT" -> ZoneOffset.ofHours(-6);
            case "MST", "PDT" -> ZoneOffset.ofHours(-7);
            case "PST" -> ZoneOffset.ofHours(-8);
            default -> ZoneOffset.of(zone);
        };
    }
}
