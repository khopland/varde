package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class FifoCursorTest {

    private static final long START = Long.MIN_VALUE;
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    private long nanos = 1_000;
    private final FifoCursor cursor = new FifoCursor(() -> nanos);

    @Test
    void goesOnAfterTheLastTaskAndStartsOverNowAndThen() {
        assertThat(cursor.next()).isEqualTo(START);
        assertThat(claimed(START, 10, task(5), task(7), task(6))).as("started at the front, so nothing is left behind").isFalse();
        assertThat(cursor.next()).isEqualTo(7);
        assertThat(claimed(7, 10, task(9))).as("a task may have turned up behind 7").isTrue();
        assertThat(cursor.next()).isEqualTo(9);

        pass(Duration.ofMillis(100).minusNanos(1));
        assertThat(cursor.next()).isEqualTo(9);
        pass(Duration.ofNanos(1));
        assertThat(cursor.next()).isEqualTo(START);
        assertThat(cursor.next()).as("one claim is enough").isEqualTo(9);
        assertThat(claimed(START, 10)).isFalse();
        assertThat(cursor.next()).as("nothing found changes nothing").isEqualTo(9);
    }

    @Test
    void startsOverWhenAsked() {
        cursor.next();
        claimed(START, 10, task(5));
        assertThat(cursor.next()).isEqualTo(5);
        cursor.startOver();
        assertThat(cursor.next()).isEqualTo(START);
    }

    @Test
    void aHigherPriorityStandsFurtherAhead() {
        cursor.next();
        claimed(START, 10, task(5), task(9, 1));
        assertThat(cursor.next()).isEqualTo(5);
        claimed(5, 10, task(8, 2));
        assertThat(cursor.next()).as("does not go back").isEqualTo(5);
    }

    /** Advances immediately past brand-new tasks; periodic start-over catches late commits. */
    @Test
    void advancesImmediatelyPastNewTasks() {
        cursor.next();
        claimed(START, 10, task(5));
        assertThat(cursor.next()).isEqualTo(5);
        claimed(5, 10, task(7));
        assertThat(cursor.next()).isEqualTo(7);
        pass(Duration.ofMillis(100));
        assertThat(cursor.next()).isEqualTo(START);
        claimed(START, 10);
        assertThat(cursor.next()).isEqualTo(7);
    }

    /** Many tasks turned up behind it. The next claims go on from there instead of starting over for each. */
    @Test
    void goesBackToAFullClaimFromTheFront() {
        cursor.next();
        claimed(START, 10, task(50));
        cursor.startOver();
        cursor.next();
        claimed(START, 2, task(10));
        assertThat(cursor.next()).as("the claim found all there was").isEqualTo(50);
        claimed(START, 2, task(10), task(11));
        assertThat(cursor.next()).isEqualTo(11);
        claimed(START, 1, task(60));
        assertThat(cursor.next()).isEqualTo(60);
        claimed(START, 1, task(3, 1));
        assertThat(cursor.next()).as("another priority says nothing about this one").isEqualTo(60);
        claimed(60, 1, task(20));
        assertThat(cursor.next()).as("only a claim from the front goes back").isEqualTo(60);
    }

    /** Another claim found tasks that this one passed by, so what this one reached says nothing. */
    @Test
    void aClaimFromBeyondTheCursorDoesNotMoveIt() {
        cursor.next();
        claimed(START, 10, task(50));
        long from = cursor.next();
        claimed(START, 1, task(10));
        claimed(from, 10, task(80));
        assertThat(cursor.next()).isEqualTo(10);
    }

    @Test
    void startsOverLessOftenWhenThatTakesLong() {
        cursor.next();
        pass(Duration.ofMillis(30));
        claimed(START, 10, task(5));
        pass(Duration.ofMillis(299));
        assertThat(cursor.next()).isEqualTo(5);
        pass(Duration.ofMillis(1));
        assertThat(cursor.next()).isEqualTo(START);
        claimed(START, 10);
        pass(Duration.ofMillis(99));
        assertThat(cursor.next()).isEqualTo(5);
        pass(Duration.ofMillis(1));
        assertThat(cursor.next()).isEqualTo(START);
    }

    /** A single negative-priority task must not trap the cursor in that band when normal traffic resumes. */
    @Test
    void recoversFromNegativePriorityDipToNormalTraffic() {
        cursor.next();
        claimed(START, 10, task(100, -1));
        long negativePos = cursor.next();
        assertThat(negativePos >> 47).isEqualTo(1L);

        // First normal-priority trickle leaves cursor in place; second consecutive claim moves it back to band 0
        claimed(negativePos, 10, task(101, 0));
        assertThat(cursor.next()).isEqualTo(negativePos);
        claimed(negativePos, 10, task(102, 0));
        assertThat(cursor.next()).isEqualTo(102L);
        claimed(102L, 10, task(103, 0));
        assertThat(cursor.next()).isEqualTo(103L);
    }

    /** A sustained higher-priority burst advances its own cursor, then returns to normal priority when drained. */
    @Test
    void tracksSustainedHigherPriorityBurstAndReturnsWhenDrained() {
        cursor.next();
        claimed(START, 10, task(50, 0));
        assertThat(cursor.next()).isEqualTo(50L);

        // Stray higher-priority task separated by normal work never moves the cursor
        claimed(50L, 10, task(10, 1));
        assertThat(cursor.next()).isEqualTo(50L);
        claimed(50L, 10, task(55, 0));
        assertThat(cursor.next()).isEqualTo(55L);
        claimed(55L, 10, task(11, 1));
        assertThat(cursor.next()).isEqualTo(55L);

        // Second consecutive claim in priority 1 moves the cursor there and advances across the burst
        claimed(55L, 10, task(12, 1));
        long prio1Pos = 12L - (1L << 47);
        assertThat(cursor.next()).isEqualTo(prio1Pos);
        claimed(prio1Pos, 10, task(20, 1));
        assertThat(cursor.next()).isEqualTo(20L - (1L << 47));

        // Once priority 1 drains and priority 0 tasks are claimed, cursor advances back to priority 0
        claimed(20L - (1L << 47), 10, task(60, 0));
        assertThat(cursor.next()).isEqualTo(60L);
    }

    private boolean claimed(long from, int limit, ClaimedRow... rows) {
        return cursor.claimed(from, Stream.of(rows).toList(), limit);
    }

    private void pass(Duration time) {
        nanos += time.toNanos();
    }

    private static ClaimedRow task(long id) {
        return task(id, 0);
    }

    private static ClaimedRow task(long id, int priority) {
        return new ClaimedRow(id, 1, NOW, "k", 1, 0, (short) priority, "txt", null, Map.of(), Map.of(), null, null, null, true);
    }
}
