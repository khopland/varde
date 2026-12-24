package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Insertion;
import java.time.Instant;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class EncodedPushTest {

    private static final Instant NOON = Instant.parse("2026-01-01T12:00:00Z");

    /** Two pushes that coalesce run when the earlier of them would have. A push without a time is due at once. */
    @ParameterizedTest
    @CsvSource({
        "    ,    ,    ,    ,     , 0", // both at once
        "    , 500,    ,    ,     , 0",
        "    ,    ,    , 500,     , 0",
        "    , 500,    , 700,     , 500",
        "    , 700,    , 500,     , 500",
        "12  ,    , 13 ,    , 12  ,    ",
        "13  ,    , 12 ,    , 12  ,    ",
        "12  ,    ,    , 500, 12  , 500", // only the database knows which one is first
        "    , 500, 12 ,    , 12  , 500",
        "12  ,    ,    ,    , 12  , 0"
    })
    void coalescedPushesRunWhenTheEarlierOneWould(
        @Nullable Integer hour, @Nullable Long delay, @Nullable Integer nextHour, @Nullable Long nextDelay,
        @Nullable Integer expectedHour, @Nullable Long expectedDelay
    ) {
        EncodedPush merged = push(at(hour), delay, 0, null).coalesce(push(at(nextHour), nextDelay, 0, null));
        assertThat(merged.runAt()).isEqualTo(at(expectedHour));
        assertThat(merged.delayMicros()).isEqualTo(expectedDelay);
    }

    @Test
    void theLaterPushDecidesTheRest() {
        EncodedPush first = push(null, null, 3, 11L);
        EncodedPush second = new EncodedPush("k", "json", new byte[] {2}, "{\"a\":\"2\"}", "{\"b\":\"2\"}", Insertion.COALESCE, (short) 1,
            null, null, null, null, 9L, null, null, false, null, null, false);
        EncodedPush merged = first.coalesce(second);
        assertThat(merged.contentType()).isEqualTo("json");
        assertThat(merged.payload()).containsExactly(2);
        assertThat(merged.headersJson()).isEqualTo("{\"a\":\"2\"}");
        assertThat(merged.systemMetaJson()).isEqualTo("{\"b\":\"2\"}");
        assertThat(merged.ttlMicros()).isEqualTo(9L);
        assertThat(merged.priority()).as("the higher one").isEqualTo((short) 3);
        assertThat(second.coalesce(first).priority()).isEqualTo((short) 3);
        assertThat(merged.parentId()).as("known from the first only").isEqualTo(11L);
        assertThat(merged.rootId()).isEqualTo(12L);
        assertThat(first.coalesce(push(null, null, 0, 21L))).satisfies(m -> {
            assertThat(m.parentId()).isEqualTo(21L);
            assertThat(m.rootId()).isEqualTo(22L);
        });
    }

    private static @Nullable Instant at(@Nullable Integer hour) {
        return hour == null ? null : NOON.plusSeconds((hour - 12) * 3600L);
    }

    private static EncodedPush push(@Nullable Instant runAt, @Nullable Long delay, int priority, @Nullable Long parent) {
        return new EncodedPush("k", "txt", new byte[] {1}, "{\"a\":\"1\"}", "{\"b\":\"1\"}", Insertion.COALESCE, (short) priority,
            null, null, runAt, delay, 5L, parent, parent == null ? null : parent + 1, false, null, null, false);
    }
}
