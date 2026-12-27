package io.github.khopland.varde.recurring;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class VardeSchedulerControlsTest {

    static final TopicRef<String> CTRL_TICKS_TOPIC = TopicRef.of("ctrl-ticks", String.class);

    private final List<String> received = new CopyOnWriteArrayList<>();
    private final List<Instant> scheduledFor = new CopyOnWriteArrayList<>();

    private final class CtrlTicksHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return CTRL_TICKS_TOPIC; }
        @Override
        public Decision handle(Task<String> task) {
            received.add(task.payload());
            scheduledFor.add(task.scheduledFor());
            return Decision.success();
        }
    }

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.handler(new CtrlTicksHandler()));

    private final List<String> observerEvents = new CopyOnWriteArrayList<>();
    private VardeScheduler scheduler;

    @BeforeEach
    void setUp() {
        SchedulerObserver observer = new SchedulerObserver() {
            @Override
            public void onFired(String scheduleName, String topicName, boolean manual, long durationNanos) {
                observerEvents.add("fired:" + scheduleName + ":" + topicName + ":" + manual);
            }

            @Override
            public void onFireFailed(String scheduleName, String topicName, Throwable error, long durationNanos) {
                observerEvents.add("failed:" + scheduleName + ":" + topicName);
            }
        };
        scheduler = new VardeScheduler(ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(),
            ext::clockOffset, observer);
    }

    @Test
    void listFindTriggerNowPauseResumeDeleteAndObserver() {
        assertThat(scheduler.list()).isEmpty();
        assertThat(scheduler.find("missing")).isEmpty();
        assertThat(scheduler.triggerNow("missing")).isFalse();
        assertThat(scheduler.pause("missing")).isFalse();
        assertThat(scheduler.resume("missing")).isFalse();
        assertThat(scheduler.delete("missing")).isFalse();

        scheduler.register(RecurringSchedule.fixedRate("alpha", CTRL_TICKS_TOPIC, "k-a", "A", Duration.ofHours(1)));
        scheduler.register(RecurringSchedule.fixedRate("beta", CTRL_TICKS_TOPIC, "k-b", "B", Duration.ofMinutes(30)));

        List<ScheduleInfo> listed = scheduler.list();
        assertThat(listed).extracting(ScheduleInfo::name).containsExactly("alpha", "beta");

        ScheduleInfo alpha = scheduler.find("alpha").orElseThrow();
        assertThat(alpha.topicName()).isEqualTo("ctrl-ticks");
        assertThat(alpha.paused()).isFalse();
        assertThat(alpha.lastFiredAt()).isNull();
        Instant originalNextFire = alpha.nextFireAt();

        // Pause / resume boolean returns
        assertThat(scheduler.pause("alpha")).isTrue();
        assertThat(scheduler.pause("alpha")).isFalse(); // already paused
        assertThat(scheduler.find("alpha").orElseThrow().paused()).isTrue();

        // Manual trigger works even while paused without shifting nextFireAt
        assertThat(scheduler.triggerNow("alpha")).isTrue();
        ScheduleInfo afterTrigger = scheduler.find("alpha").orElseThrow();
        assertThat(afterTrigger.lastFiredAt()).isNotNull();
        assertThat(afterTrigger.nextFireAt()).isEqualTo(originalNextFire);
        assertThat(observerEvents).containsExactly("fired:alpha:ctrl-ticks:true");

        ext.tester().drain(CTRL_TICKS_TOPIC);
        assertThat(received).containsExactly("A");
        assertThat(scheduledFor).containsExactly(afterTrigger.lastFiredAt());

        assertThat(scheduler.resume("alpha")).isTrue();
        assertThat(scheduler.resume("alpha")).isFalse(); // already resumed

        // Scheduled fire triggers observer with manual=false
        ext.advanceClock(Duration.ofMinutes(30));
        assertThat(scheduler.fireDueOnce()).isEqualTo(1);
        assertThat(observerEvents).containsExactly("fired:alpha:ctrl-ticks:true", "fired:beta:ctrl-ticks:false");

        assertThat(scheduler.delete("alpha")).isTrue();
        assertThat(scheduler.delete("alpha")).isFalse();
        assertThat(scheduler.list()).extracting(ScheduleInfo::name).containsExactly("beta");
    }

    /** An observer that throws, also an {@link Error}, and the one after it. */
    private VardeScheduler observedBy(Throwable failure, CountDownLatch fired) {
        SchedulerObserver failing = new SchedulerObserver() {
            @Override
            public void onFired(String scheduleName, String topicName, boolean manual, long durationNanos) {
                VardeSchedulerControlsTest.<RuntimeException>rethrow(failure);
            }
        };
        SchedulerObserver counting = new SchedulerObserver() {
            @Override
            public void onFired(String scheduleName, String topicName, boolean manual, long durationNanos) {
                fired.countDown();
            }

            @Override
            public void onFireFailed(String scheduleName, String topicName, Throwable error, long durationNanos) {
                observerEvents.add("failed:" + scheduleName + ":" + topicName);
            }
        };
        return new VardeScheduler(ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), ext::clockOffset,
            SchedulerObserver.composite(List.of(failing, counting)));
    }

    @SuppressWarnings("unchecked")
    private static <X extends Throwable> void rethrow(Throwable t) throws X {
        throw (X) t;
    }

    @Test
    void aFailingObserverDoesNotFailTheTriggerItHearsOf() {
        CountDownLatch fired = new CountDownLatch(1);
        VardeScheduler observed = observedBy(new IllegalStateException("metrics are down"), fired);
        observed.register(RecurringSchedule.fixedRate("alpha", CTRL_TICKS_TOPIC, "k-a", "A", Duration.ofHours(1)));
        assertThat(observed.triggerNow("alpha")).isTrue();
        assertThat(fired.getCount()).as("the next observer hears of it too").isZero();
        assertThat(observerEvents).isEmpty();
    }

    @Test
    void schedulesGoOnAfterAnErrorInAnObserver() throws Exception {
        CountDownLatch fired = new CountDownLatch(3);
        VardeScheduler observed = observedBy(new NoClassDefFoundError("com/example/Missing"), fired);
        observed.register(RecurringSchedule.fixedRate("beta", CTRL_TICKS_TOPIC, "k-b", "B", Duration.ofSeconds(1)));
        observed.start();
        try {
            assertThat(fired.await(30, TimeUnit.SECONDS)).isTrue();
        } finally {
            observed.close();
        }
    }

    @Test
    void firesAgainAfterItWasClosedAndStarted() throws Exception {
        scheduler.register(RecurringSchedule.fixedRate("often", CTRL_TICKS_TOPIC, "k", "x", Duration.ofMillis(100)));
        for (int run = 0; run < 2; run++) {
            observerEvents.clear();
            scheduler.start();
            scheduler.start();
            assertThat(scheduler.isRunning()).isTrue();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (observerEvents.isEmpty()) {
                assertThat(System.nanoTime()).as("the schedule fires in run %d", run).isLessThan(deadline);
                Thread.sleep(10);
            }
            scheduler.close();
            scheduler.close();
            assertThat(scheduler.isRunning()).isFalse();
        }
    }
}
