package io.github.khopland.varde.feed;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CursorAdvancePlanTest {

    @Test
    void forwardPageWithMoreAdvancesAndPollsAgainAtOnce() {
        CursorAdvancePlan plan = CursorAdvancePlan.of(FeedDirection.FORWARD, false, null,
            "a", null, null, false, "b", true, false, false, false);
        assertThat(plan.emptyPoll()).isFalse();
        assertThat(plan.passEnded()).isFalse();
        assertThat(plan.markCompleted()).isFalse();
        assertThat(plan.nextCursor()).isEqualTo("b");
        assertThat(plan.delayNextPoll()).isFalse();
    }

    @Test
    void forwardEmptyPageThatDidNotMoveIsAnEmptyPoll() {
        CursorAdvancePlan plan = CursorAdvancePlan.of(FeedDirection.FORWARD, false, null,
            "a", null, null, false, "a", false, true, false, true);
        assertThat(plan.emptyPoll()).isTrue();
    }

    @Test
    void oneShotCompletesWhenThePassEnds() {
        CursorAdvancePlan plan = CursorAdvancePlan.of(FeedDirection.FORWARD_ONCE, false, null,
            "a", null, null, false, "b", false, false, false, false);
        assertThat(plan.markCompleted()).isTrue();
        assertThat(plan.emptyPoll()).isFalse();
    }

    @Test
    void stopConditionCompletesAForwardFeed() {
        CursorAdvancePlan plan = CursorAdvancePlan.of(FeedDirection.FORWARD, false, null,
            "a", null, null, false, "b", true, false, true, false);
        assertThat(plan.markCompleted()).isTrue();
    }

    @Test
    void backwardThenForwardSwitchesToTheForwardCursorWhenTheScanEnds() {
        CursorAdvancePlan plan = CursorAdvancePlan.of(FeedDirection.BACKWARD_THEN_FORWARD, false, "head",
            "x", null, null, false, "y", false, false, false, true);
        assertThat(plan.transitionToForward()).isTrue();
        assertThat(plan.markInitialScanDone()).isTrue();
        assertThat(plan.markCompleted()).isFalse();
        assertThat(plan.nextCursor()).isEqualTo("head");
        assertThat(plan.clearRunKeysAfterCommit()).isTrue();
        assertThat(plan.delayNextPoll()).isFalse();
    }

    @Test
    void continuousBackwardBurstKeepsItsHeadUntilItEnds() {
        CursorAdvancePlan midBurst = CursorAdvancePlan.of(FeedDirection.BACKWARD, true, null,
            "c", "head", "low", false, "d", true, false, false, true);
        assertThat(midBurst.nextCursor()).isEqualTo("d");
        assertThat(midBurst.lowerCursor()).isEqualTo("low");
        assertThat(midBurst.upperCursor()).isEqualTo("head");
        assertThat(midBurst.persistRunKeys()).isTrue();

        CursorAdvancePlan ended = CursorAdvancePlan.of(FeedDirection.BACKWARD, true, null,
            "c", "head", "low", false, "d", false, false, false, true);
        assertThat(ended.nextCursor()).isEqualTo("head");
        assertThat(ended.lowerCursor()).isEqualTo("head");
        assertThat(ended.upperCursor()).isNull();
        assertThat(ended.delayNextPoll()).isTrue();
        assertThat(ended.markCompleted()).isFalse();
    }

    @Test
    void singlePageBurstKeepsRunKeysInMemory() {
        CursorAdvancePlan plan = CursorAdvancePlan.of(FeedDirection.BACKWARD, false, null,
            "low", "head", "low", true, "low", false, false, false, true);
        assertThat(plan.persistRunKeys()).isFalse();
        assertThat(plan.clearRunKeysAfterCommit()).isFalse();
        assertThat(plan.markInitialScanDone()).isTrue();
    }
}
