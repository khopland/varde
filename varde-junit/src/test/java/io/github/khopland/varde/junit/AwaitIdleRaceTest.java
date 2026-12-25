package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.TopicExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** {@code awaitIdle} looks with several queries, and a worker may claim between two of them. */
class AwaitIdleRaceTest {

    @VardeName("await-idle-race")
    interface RaceTopic extends TopicHandler<String> {}

    private final CountDownLatch mayClaim = new CountDownLatch(1);
    private final CountDownLatch claimed = new CountDownLatch(1);
    private final CountDownLatch mayStart = new CountDownLatch(1);
    private final List<String> handled = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .extension(new StopsAroundTheClaim())
        .handler(new RaceTopic() {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.concurrency(1).batchSize(1);
            }

            @Override
            public Decision handle(Task<String> task) {
                handled.add(task.identifier());
                return Decision.success();
            }
        }));

    @Test
    void waitsForATaskThatIsClaimedWhileItLooks() {
        Thread tester = Thread.currentThread();
        AtomicInteger asked = new AtomicInteger();
        ext.varde().push(TaskDraft.of(RaceTopic.class, "claimed-meanwhile", "x"));
        // The tester asks for holds before it reads the stats, and again before it looks for something to claim
        ((VardeEngine) ext.varde()).testHooks().setTopicHold(_ -> {
            if (Thread.currentThread() == tester) {
                switch (asked.incrementAndGet()) {
                    case 1 -> { }
                    case 2 -> {
                        mayClaim.countDown();
                        await(claimed);
                    }
                    default -> mayStart.countDown();
                }
            }
            return false;
        });
        try {
            ext.tester().awaitIdle(Duration.ofSeconds(20));
            assertThat(handled).containsExactly("claimed-meanwhile");
        } finally {
            mayClaim.countDown();
            mayStart.countDown();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(20, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private final class StopsAroundTheClaim implements TopicExtension {
        @Override
        public String name() {
            return "stops-around-the-claim";
        }

        @Override
        public ClaimGate claimGate(String topic, TopicOptions options) {
            return new ClaimGate() {
                @Override
                public ClaimPermit beforeClaim(int maxTasks) {
                    AwaitIdleRaceTest.await(mayClaim);
                    return ClaimPermit.allow(maxTasks);
                }

                @Override
                public void afterClaim(int allowed, int count) {
                    if (count > 0) {
                        claimed.countDown();
                        AwaitIdleRaceTest.await(mayStart);
                    }
                }
            };
        }
    }
}
