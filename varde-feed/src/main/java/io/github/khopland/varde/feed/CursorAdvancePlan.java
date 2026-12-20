package io.github.khopland.varde.feed;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * What one cursor poll does to its partition once the page is read: the cursors it stores, whether the pass, the
 * burst or the initial scan ended, and how the next poll is scheduled. It holds the direction rules and nothing else,
 * so it needs neither a source nor a database.
 *
 * @param emptyPoll the poll read nothing and the cursor did not move: record an empty poll and write nothing else
 * @param passEnded the read reached the end of its pass (the source has no more, a stop condition fired, or the
 *     cursor stopped moving)
 * @param markCompleted the partition is done for good: a one-shot direction finished, or a stop condition fired
 * @param markInitialScanDone the first backward pass ended
 * @param transitionToForward a {@link FeedDirection#BACKWARD_THEN_FORWARD} partition switches to reading forward
 * @param nextCursor the cursor to store
 * @param lowerCursor the continuous-backward low-water mark to store
 * @param upperCursor the continuous-backward burst head to store; {@code null} once the burst ended
 * @param persistRunKeys run-scoped dedup keys go to {@code feed_seen_key} as run-scoped rows, rather than staying in
 *     memory for a burst that fits in one page
 * @param clearRunKeysAfterCommit the run ended, so its dedup keys are cleared in the same transaction
 * @param delayNextPoll the next poll waits for the poll interval rather than running at once
 */
record CursorAdvancePlan(
    boolean emptyPoll,
    boolean passEnded,
    boolean markCompleted,
    boolean markInitialScanDone,
    boolean transitionToForward,
    String nextCursor,
    @Nullable String lowerCursor,
    @Nullable String upperCursor,
    boolean persistRunKeys,
    boolean clearRunKeysAfterCommit,
    boolean delayNextPoll
) {

    /** Whether a partition reads backward this poll. */
    static boolean readsBackward(FeedDirection direction, boolean initialScanDone) {
        return direction == FeedDirection.BACKWARD
            || direction == FeedDirection.BACKWARD_ONCE
            || (direction == FeedDirection.BACKWARD_THEN_FORWARD && !initialScanDone);
    }

    /**
     * @param direction the feed's direction
     * @param initialScanDone the partition finished its first backward pass
     * @param forwardCursor where a {@link FeedDirection#BACKWARD_THEN_FORWARD} partition continues forward
     * @param currentCursor the stored cursor this poll started from
     * @param burstUpper the head of the current continuous-backward burst, or of the burst this poll started
     * @param burstLower the continuous-backward low-water mark
     * @param burstFirstPage this poll started a continuous-backward burst
     * @param readCursor the cursor the page returned as its next position
     * @param more the source has more entries after the page
     * @param pageEmpty the page had no entries
     * @param stopped a stop condition fired inside the page
     * @param runScopedDedup the feed deduplicates per run
     */
    static CursorAdvancePlan of(
        FeedDirection direction,
        boolean initialScanDone,
        @Nullable String forwardCursor,
        String currentCursor,
        @Nullable String burstUpper,
        @Nullable String burstLower,
        boolean burstFirstPage,
        String readCursor,
        boolean more,
        boolean pageEmpty,
        boolean stopped,
        boolean runScopedDedup
    ) {
        boolean continuousBackward = direction == FeedDirection.BACKWARD;
        boolean backward = readsBackward(direction, initialScanDone);
        String readStart = burstFirstPage ? Objects.requireNonNull(burstUpper, "burstUpper") : currentCursor;
        boolean passEnded = stopped || !more || (pageEmpty && readCursor.equals(readStart));
        boolean burstEnded = continuousBackward && passEnded;
        boolean transitionToForward = backward && direction == FeedDirection.BACKWARD_THEN_FORWARD && passEnded;
        boolean markInitialScanDone = transitionToForward || (burstEnded && !initialScanDone);
        boolean markCompleted = !transitionToForward && !continuousBackward
            && (stopped || (direction.isOneShot() && passEnded));

        String nextCursor = readCursor;
        @Nullable String lowerCursor = null;
        @Nullable String upperCursor = null;
        if (continuousBackward) {
            String upperHead = Objects.requireNonNull(burstUpper, "burstUpper");
            if (burstEnded) {
                nextCursor = upperHead;
                lowerCursor = upperHead;
            } else {
                lowerCursor = burstLower;
                upperCursor = upperHead;
            }
        } else if (transitionToForward) {
            nextCursor = Objects.requireNonNullElse(forwardCursor, readCursor);
        }

        boolean emptyPoll = !markCompleted && !transitionToForward && !continuousBackward
            && pageEmpty && readCursor.equals(currentCursor);
        // An idle-started continuous BACKWARD burst that fits in one page has no earlier rows in
        // varde.feed_seen_key (run_scoped) and needs none after commit.
        boolean persistRunKeys = runScopedDedup && !(burstFirstPage && burstEnded);
        boolean clearRunKeysAfterCommit = persistRunKeys && (passEnded || markCompleted || transitionToForward);
        boolean delayNextPoll = burstEnded || (!continuousBackward && !more && !transitionToForward);
        return new CursorAdvancePlan(emptyPoll, passEnded, markCompleted, markInitialScanDone, transitionToForward,
            nextCursor, lowerCursor, upperCursor, persistRunKeys, clearRunKeysAfterCommit, delayNextPoll);
    }
}
