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
    private static final Instant LONG_AGO = NOW.minusSeconds(60);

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

    /** Ids are given out before a push commits, so a task with a lower id may still turn up. */
    @Test
    void waitsASecondBeforeItPassesNewTasks() {
        cursor.next();
        claimed(START, 10, task(5));
        claimed(5, 10, task(7, 0, NOW.minusSeconds(1)));
        assertThat(cursor.next()).as("exactly a second is not over a second").isEqualTo(5);
        pass(Duration.ofMillis(50));
        claimed(5, 10, task(9, 0, NOW)); // does not put it off
        pass(Duration.ofMillis(49));
        assertThat(cursor.next()).isEqualTo(5);

        pass(Duration.ofMillis(900));
        assertThat(cursor.next()).isEqualTo(START);
        claimed(START, 10);
        assertThat(cursor.next()).isEqualTo(5);
        pass(Duration.ofMillis(1));
        assertThat(cursor.next()).isEqualTo(7);
        assertThat(cursor.next()).isEqualTo(7);
        claimed(7, 10, task(9, 0, NOW));
        assertThat(cursor.next()).isEqualTo(7);
        pass(Duration.ofSeconds(1));
        assertThat(cursor.next()).isEqualTo(START);
        assertThat(cursor.next()).isEqualTo(9);
    }

    @Test
    void whatWasOnlySeenLatelyDoesNotTakeItBack() {
        cursor.next();
        claimed(START, 10, task(5));
        claimed(5, 10, task(7, 0, NOW));
        claimed(5, 10, task(20));
        assertThat(cursor.next()).isEqualTo(20);
        pass(Duration.ofSeconds(1));
        cursor.next(); // starts over
        assertThat(cursor.next()).isEqualTo(20);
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

    @Test
    void goingBackForgetsWhatItWaitedFor() {
        cursor.next();
        claimed(START, 10, task(50));
        claimed(50, 10, task(70, 0, NOW));
        claimed(START, 1, task(10));
        pass(Duration.ofSeconds(1));
        cursor.next(); // starts over
        assertThat(cursor.next()).isEqualTo(10);
    }

    @Test
    void aFullClaimFromTheFrontThatEndsAtTheCursorForgetsNothing() {
        cursor.next();
        claimed(START, 10, task(50));
        claimed(50, 10, task(70, 0, NOW));
        claimed(START, 1, task(50));
        pass(Duration.ofSeconds(1));
        cursor.next(); // starts over
        assertThat(cursor.next()).isEqualTo(70);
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

    private boolean claimed(long from, int limit, ClaimedRow... rows) {
        return cursor.claimed(from, Stream.of(rows).toList(), limit, NOW);
    }

    private void pass(Duration time) {
        nanos += time.toNanos();
    }

    private static ClaimedRow task(long id) {
        return task(id, 0);
    }

    private static ClaimedRow task(long id, int priority) {
        return task(id, priority, LONG_AGO);
    }

    private static ClaimedRow task(long id, int priority, Instant createdAt) {
        return new ClaimedRow(id, 1, createdAt, "k", 1, 0, (short) priority, "txt", null, Map.of(), Map.of(), null, null, null, true);
    }
}
