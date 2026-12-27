package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.TopicExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for a race in {@link VardeTester#claimOnly}: a worker that had already passed its
 * topic-hold check but not yet claimed was invisible to the hold installer, so it could claim a
 * held topic's task after {@code claimOnly} returned.
 */
class ClaimHoldRaceTest {

    private static final String HELD_NAME = "hold-race-held";

    static final TopicRef<String> ALLOWED_TOPIC = TopicRef.of("hold-race-allowed", String.class);
    interface AllowedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return ALLOWED_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    static final TopicRef<String> HELD_TOPIC = TopicRef.of(HELD_NAME, String.class);
    interface HeldTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return HELD_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    private final AtomicBoolean gateArmed = new AtomicBoolean(true);
    private final CountDownLatch workerInClaimWindow = new CountDownLatch(1);
    private final CountDownLatch releaseGate = new CountDownLatch(1);
    private final List<String> heldHandled = new CopyOnWriteArrayList<>();

    // Parks the HELD topic's worker inside its claim window: after the hold check, before the claim query.
    private final TopicExtension parkingGate = new TopicExtension() {
        @Override
        public String name() {
            return "parking-gate";
        }

        @Override
        public boolean appliesTo(String topic, TopicOptions options) {
            return topic.equals(HELD_NAME);
        }

        @Override
        public ClaimGate claimGate(String topic, TopicOptions options) {
            return maxTasks -> {
                if (gateArmed.get()) {
                    workerInClaimWindow.countDown();
                    try {
                        releaseGate.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return ClaimGate.ClaimPermit.allow(maxTasks);
            };
        }
    };

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .extension(parkingGate)
        .handler((AllowedTopic) _ -> Decision.success())
        .handler((HeldTopic) task -> {
            heldHandled.add(task.identifier());
            return Decision.success();
        })
    );

    @Test
    void claimOnlyWaitsForWorkersThatPassedTheHoldCheckBeforeReturning() throws Exception {
        VardeTester tester = ext.tester();
        assertThat(workerInClaimWindow.await(10, TimeUnit.SECONDS)).isTrue();
        ext.varde().push(TaskDraft.of(HELD_TOPIC, "h-1", "x"));

        CompletableFuture<VardeTester.Hold> holdFuture = CompletableFuture.supplyAsync(() -> tester.claimOnly(ALLOWED_TOPIC));
        try {
            // The parked worker may still claim, so the hold must not be reported as installed yet
            Thread.sleep(300);
            assertThat(holdFuture).isNotDone();

            gateArmed.set(false);
            releaseGate.countDown();
            try (VardeTester.Hold _ = holdFuture.get(10, TimeUnit.SECONDS)) {
                // Whatever the parked worker claimed finished before claimOnly returned
                assertThat(heldHandled).containsExactly("h-1");

                ext.varde().push(TaskDraft.of(HELD_TOPIC, "h-2", "y"));
                ext.varde().push(TaskDraft.of(ALLOWED_TOPIC, "a-1", "z"));
                tester.drain(ALLOWED_TOPIC);
                assertThat(heldHandled).containsExactly("h-1");
                assertThat(ext.varde().admin().topic(HELD_TOPIC).stats().ready()).isEqualTo(1);
            }
            tester.drain(HELD_TOPIC);
            assertThat(heldHandled).containsExactly("h-1", "h-2");
        } finally {
            gateArmed.set(false);
            releaseGate.countDown();
        }
    }
}
