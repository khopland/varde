package io.github.khopland.varde.recurring;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class VardeRecurringTest {

    private static final TopicRef<String> DIGEST_TOPIC = TopicRef.of("daily-digest", String.class);

    private final List<String> handled = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .topic(DIGEST_TOPIC, TopicOptions.builder().concurrency(2).batchSize(1).pollInterval(Duration.ofMillis(20)).build(), task -> {
            handled.add(task.payload());
            return Decision.success();
        })
    );

    @Test
    void cronExpressionCalculatesNextMatchingInstantInOsloTimezone() {
        CronExpression cron = CronExpression.parse("30 6 * * 1-5");
        ZoneId oslo = ZoneId.of("Europe/Oslo");
        // Friday 2026-12-11 06:30 -> next weekday match is Monday 2026-12-14 06:30
        Instant friMorning = ZonedDateTime.of(2026, 12, 11, 6, 30, 0, 0, oslo).toInstant();
        Instant next = cron.nextAfter(friMorning, oslo);
        assertThat(next.atZone(oslo)).isEqualTo(ZonedDateTime.of(2026, 12, 14, 6, 30, 0, 0, oslo));
    }

    @Test
    void schedulerFiresFixedRateWithSkipLockedAcrossThreeNodesAndPauseResume() throws Exception {
        VardeScheduler.migrate(ext.dataSource());

        try (VardeScheduler s1 = new VardeScheduler(ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), ext::clockOffset, false);
             VardeScheduler s2 = new VardeScheduler(ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), ext::clockOffset, false);
             VardeScheduler s3 = new VardeScheduler(ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), ext::clockOffset, false)) {

            s1.register(RecurringSchedule.fixedRate("hourly-report", DIGEST_TOPIC, "report-key", "run-digest", Duration.ofHours(1)));
            assertThat(s1.fireDueOnce()).isZero();

            // Advance clock by 61 minutes (keeping node lease alive!) and race 3 schedulers concurrently -> strictly 1 fire!
            ext.advanceClock(Duration.ofMinutes(61));
            CountDownLatch ready = new CountDownLatch(3);
            CountDownLatch go = new CountDownLatch(1);
            AtomicInteger totalFired = new AtomicInteger();

            try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
                VardeScheduler[] scheds = {s1, s2, s3};
                List<Future<Void>> futures = new ArrayList<>();
                for (VardeScheduler s : scheds) {
                    futures.add(exec.submit((Callable<Void>) () -> {
                        ready.countDown();
                        go.await();
                        totalFired.addAndGet(s.fireDueOnce());
                        return null;
                    }));
                }
                ready.await();
                go.countDown();
                for (Future<Void> f : futures) {
                    f.get();
                }
            }
            assertThat(totalFired.get()).isEqualTo(1);

            ext.awaitIdle(DIGEST_TOPIC, Duration.ofSeconds(5));
            assertThat(handled).containsExactly("run-digest");

            // Pause prevents firing even when overdue
            s1.pause("hourly-report");
            ext.advanceClock(Duration.ofMinutes(120));
            assertThat(s1.fireDueOnce()).isZero();

            // Resume fires cleanly on next pass
            s1.resume("hourly-report");
            assertThat(s1.fireDueOnce()).isEqualTo(1);
        }
    }
}
