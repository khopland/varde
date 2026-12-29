package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.VardeAdmin.Outcome;
import io.github.khopland.varde.VardeAdmin.QueueState;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import java.time.Instant;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/** A filter that means nothing for the tasks in question must not be ignored: the call would then change too many. */
class AdminTargetTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void aFilterOnlyGoesWithTheTasksThatHaveIt() {
        only(SelectorScope.QUEUE, "state", b -> b.state(QueueState.READY));
        only(SelectorScope.DEAD_LETTER, "deadAfter/deadBefore", b -> b.deadAfter(NOW));
        only(SelectorScope.DEAD_LETTER, "deadAfter/deadBefore", b -> b.deadBefore(NOW));
        only(SelectorScope.OUTCOME, "completedBetween", b -> b.completedAfter(NOW));
        only(SelectorScope.OUTCOME, "completedBetween", b -> b.completedBefore(NOW));
        only(SelectorScope.OUTCOME, "outcome", b -> b.outcome(Outcome.CANCELLED));
    }

    private static void only(SelectorScope scope, String filter, UnaryOperator<TaskSelector.Builder> set) {
        TaskSelector selector = set.apply(TaskSelector.builder("topic").limit(10)).build();
        for (SelectorScope other : SelectorScope.values()) {
            if (other == scope) {
                assertThat(AdminTarget.of(other, selector).isBulk()).isTrue();
            } else {
                assertThatThrownBy(() -> AdminTarget.of(other, selector)).as("%s on %s", filter, other)
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("[" + filter + "] do not apply to "
                        + switch (other) {
                            case QUEUE -> "queued-task";
                            case DEAD_LETTER -> "dead-letter";
                            case OUTCOME -> "replay";
                        });
            }
        }
    }

    @Test
    void ofTheQueuedTasksOnlySuspendedOnesHaveAReasonToSearch() {
        TaskSelector selector = TaskSelector.builder("topic").limit(10).errorContains("x").build();
        assertThatThrownBy(() -> AdminTarget.of(SelectorScope.QUEUE, selector)).hasMessageContaining("[errorContains]");
        assertThat(AdminTarget.of(SelectorScope.QUEUE, selector, true).isBulk()).isTrue();
        assertThat(AdminTarget.of(SelectorScope.DEAD_LETTER, selector).isBulk()).isTrue();
        assertThat(AdminTarget.of(SelectorScope.OUTCOME, selector).isBulk()).isTrue();
        assertThat(AdminTarget.of(SelectorScope.QUEUE, TaskSelector.builder("topic").limit(10).state(QueueState.SUSPENDED).errorContains("x").build())
            .isBulk()).isTrue();
    }

    @Test
    void idsAreNotABulk() {
        assertThat(AdminTarget.ids(SelectorScope.QUEUE, null, 3, 1).isBulk()).isFalse();
        assertThat(AdminTarget.ids(SelectorScope.QUEUE, null, 3, 1).isEmpty()).isFalse();
        assertThat(AdminTarget.ids(SelectorScope.QUEUE, null).isEmpty()).isTrue();
        assertThat(AdminTarget.of(SelectorScope.QUEUE, TaskSelector.builder("topic").limit(10).build()).isEmpty()).isFalse();
    }
}
