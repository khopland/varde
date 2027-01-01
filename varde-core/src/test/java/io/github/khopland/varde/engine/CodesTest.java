package io.github.khopland.varde.engine;

import io.github.khopland.varde.AttemptKind;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.QueueState;
import io.github.khopland.varde.TaskOutcome;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/** The numbers are in databases already, so that these must never have to change. */
class CodesTest {

    @Test
    void theNumbersInTheTablesStayTheSame() {
        assertThat(Ordering.values()).extracting(Codes::of).containsExactly((short) 0, (short) 1, (short) 2);
        assertThat(LaneBlocking.values()).extracting(Codes::of).containsExactly((short) 0, (short) 1, (short) 2);
        assertThat(QueueState.values()).extracting(Codes::of).containsExactly((short) 0, (short) 1, (short) 2, (short) 3);
        assertThat(Codes.allOutcomes()).containsExactly((short) 1, (short) 2, (short) 3, (short) 4, (short) 5);
        assertThat(TaskOutcome.values()).containsExactly(
            TaskOutcome.SUCCEEDED, TaskOutcome.CANCELLED, TaskOutcome.EXPIRED, TaskOutcome.DISCARDED, TaskOutcome.FILTERED);
    }

    @Test
    void eachNumberIsReadAsWhatItWasWrittenFor() {
        assertThat(Ordering.values()).allSatisfy(o -> assertThat(Codes.ordering(Codes.of(o))).isEqualTo(o));
        assertThat(LaneBlocking.values()).allSatisfy(b -> assertThat(Codes.laneBlocking(Codes.of(b))).isEqualTo(b));
        assertThat(TaskOutcome.values()).allSatisfy(o -> assertThat(Codes.outcome(Codes.of(o))).isEqualTo(o));
        assertThat(BatchInfo.State.values()).allSatisfy(s -> assertThat(Codes.batchState(s.ordinal())).isEqualTo(s));
        assertThat(AttemptKind.values()).allSatisfy(k -> assertThat(Codes.attemptKind(k.ordinal())).isEqualTo(k));
    }

    @Test
    void anUnknownNumberSaysOfWhat() {
        assertThatIllegalArgumentException().isThrownBy(() -> Codes.outcome(9)).withMessage("Unknown TaskOutcome code: 9");
        assertThatIllegalArgumentException().isThrownBy(() -> Codes.batchState(9)).withMessage("Unknown BatchInfo.State code: 9");
        assertThatIllegalArgumentException().isThrownBy(() -> Codes.attemptKind(9)).withMessage("Unknown AttemptKind code: 9");
    }
}
