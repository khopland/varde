package io.github.khopland.varde.engine;

import io.github.khopland.varde.extension.ClaimGate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Every gate that allowed a claim hears what came of it, the last one first. */
class ClaimGateCoordinatorTest {

    private final List<String> heard = new ArrayList<>();

    private ClaimGate gate(String name, boolean fails, IntFunction<ClaimGate.ClaimPermit> answer) {
        return new ClaimGate() {
            @Override
            public ClaimPermit beforeClaim(int maxTasks) {
                heard.add(name + " asked for " + maxTasks);
                return answer.apply(maxTasks);
            }

            @Override
            public void afterClaim(int allowed, int claimed) {
                heard.add(name + " allowed " + allowed + ", " + claimed + " claimed");
                if (fails) {
                    throw new IllegalStateException("after");
                }
            }

            @Override
            public void onBatchFinished(int claimed) {
                heard.add(name + ": " + claimed + " finished");
                if (fails) {
                    throw new IllegalStateException("finished");
                }
            }
        };
    }

    private ClaimGate allows(String name, int tasks) {
        return gate(name, false, _ -> ClaimGate.ClaimPermit.allow(tasks));
    }

    @Test
    void theGatesNarrowAClaimInTurn() {
        ClaimGateCoordinator gates = new ClaimGateCoordinator(List.of(allows("a", 9), allows("b", 3)), "mail");
        ClaimGateCoordinator.Grant grant = gates.acquire(5);
        assertThat(grant.limit()).isEqualTo(3);
        assertThat(grant.deferDelay()).isNull();
        grant.release(2);
        grant.release(2);
        try (CapturedLog log = new CapturedLog()) {
            gates.batchFinished(2);
            assertThat(log.lines("onBatchFinished failed")).isEmpty();
        }
        assertThat(heard).containsExactly("a asked for 5", "b asked for 5", "b allowed 3, 2 claimed", "a allowed 5, 2 claimed",
            "b: 2 finished", "a: 2 finished");
    }

    @Test
    void aGateThatDefersGivesBackWhatTheOthersAllowed() {
        Duration delay = Duration.ofSeconds(2);
        ClaimGateCoordinator.Grant grant = new ClaimGateCoordinator(List.of(allows("a", 9), allows("b", 3),
            gate("c", false, _ -> ClaimGate.ClaimPermit.defer(delay)), allows("d", 1)), "mail").acquire(5);
        assertThat(grant.deferDelay()).isEqualTo(delay);
        assertThat(grant.limit()).isZero();
        grant.release(0);
        assertThat(heard).containsExactly("a asked for 5", "b asked for 5", "c asked for 3", "b allowed 3, 0 claimed", "a allowed 5, 0 claimed");
    }

    @Test
    void soDoesOneThatFails() {
        ClaimGateCoordinator gates = new ClaimGateCoordinator(List.of(allows("a", 9), gate("b", false, _ -> {
            throw new IllegalStateException("no answer");
        })), "mail");
        assertThatThrownBy(() -> gates.acquire(5)).hasMessage("no answer");
        assertThat(heard).containsExactly("a asked for 5", "b asked for 5", "a allowed 5, 0 claimed");
    }

    @Test
    void whatAGateThrowsAfterwardsIsLoggedAndTheOthersStillHear() {
        ClaimGateCoordinator gates = new ClaimGateCoordinator(
            List.of(allows("a", 9), gate("b", true, ClaimGate.ClaimPermit::allow)), "mail");
        try (CapturedLog log = new CapturedLog()) {
            gates.acquire(5).release(1);
            gates.batchFinished(1);
            assertThat(log.lines("ClaimGate.afterClaim failed on topic mail: java.lang.IllegalStateException: after")).hasSize(1);
            assertThat(log.lines("ClaimGate.onBatchFinished failed on topic mail: java.lang.IllegalStateException: finished")).hasSize(1);
        }
        assertThat(heard).endsWith("b allowed 5, 1 claimed", "a allowed 5, 1 claimed", "b: 1 finished", "a: 1 finished");
    }
}
