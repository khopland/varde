package io.github.khopland.varde.recurring;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeRecurringTest {

    @VardeName("daily-digest")
    interface DailyDigestTopic extends TopicSpec<String> {}

    private final List<String> handled = new CopyOnWriteArrayList<>();
    private final List<Map<String, String>> handledHeaders = new CopyOnWriteArrayList<>();

    private final class DailyDigestHandler implements DailyDigestTopic, TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.concurrency(2).batchSize(1).pollInterval(Duration.ofMillis(20));
        }

        @Override
        public Decision handle(Task<String> task) {
            handled.add(task.payload());
            handledHeaders.add(task.headers());
            return Decision.success();
        }
    }

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b.handler(new DailyDigestHandler()));

    @Test
    void cronExpressionHandlesWeekdaysDomOrDowDstTransitionsAndInvalidSteps() {
        ZoneId oslo = ZoneId.of("Europe/Oslo");

        // 1) Weekday rollover
        CronExpression weekday = CronExpression.parse("30 6 * * 1-5");
        Instant friMorning = ZonedDateTime.of(2026, 12, 11, 6, 30, 0, 0, oslo).toInstant();
        assertThat(weekday.nextAfter(friMorning, oslo).atZone(oslo))
            .isEqualTo(ZonedDateTime.of(2026, 12, 14, 6, 30, 0, 0, oslo));

        // 2) M-3: Standard Vixie OR semantics when BOTH DOM and DOW are restricted
        CronExpression domOrDow = CronExpression.parse("0 0 1 * 1");
        Instant dec1 = ZonedDateTime.of(2026, 12, 1, 0, 0, 0, 0, ZoneOffset.UTC).toInstant();
        // 2026-12-07 is Monday -> matches DOW=1 instead of jumping to 2027-02-01
        assertThat(domOrDow.nextAfter(dec1, ZoneOffset.UTC).atZone(ZoneOffset.UTC))
            .isEqualTo(ZonedDateTime.of(2026, 12, 7, 0, 0, 0, 0, ZoneOffset.UTC));

        // 3) M-4: Europe/Oslo DST fall-back (2026-10-25 02:30 occurs twice: +02:00 then +01:00 -> fires ONCE!)
        CronExpression twoThirty = CronExpression.parse("30 2 * * *");
        Instant beforeFallBack = ZonedDateTime.of(2026, 10, 25, 1, 59, 0, 0, oslo).toInstant();
        Instant firstFire = twoThirty.nextAfter(beforeFallBack, oslo);
        assertThat(firstFire).isEqualTo(ZonedDateTime.of(2026, 10, 25, 2, 30, 0, 0, oslo).withEarlierOffsetAtOverlap().toInstant());
        // Next fire after firstFire must jump to Oct 26, NOT fire again at 02:30+01:00!
        Instant afterFirstFire = twoThirty.nextAfter(firstFire, oslo);
        assertThat(afterFirstFire.atZone(oslo)).isEqualTo(ZonedDateTime.of(2026, 10, 26, 2, 30, 0, 0, oslo));

        // 4) M-4: Europe/Oslo DST spring-forward (2026-03-29 02:00 -> 03:00 gap -> fires once at 03:00+02:00!)
        Instant beforeSpringForward = ZonedDateTime.of(2026, 3, 29, 1, 59, 0, 0, oslo).toInstant();
        Instant gapFire = twoThirty.nextAfter(beforeSpringForward, oslo);
        assertThat(gapFire.atZone(oslo)).isEqualTo(ZonedDateTime.of(2026, 3, 29, 3, 0, 0, 0, oslo));
        assertThat(twoThirty.nextAfter(gapFire, oslo).atZone(oslo))
            .isEqualTo(ZonedDateTime.of(2026, 3, 30, 2, 30, 0, 0, oslo));

        // 5) Step overflow & sub-ms validation
        assertThatThrownBy(() -> CronExpression.parse("1/2147483647 * * * *"))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RecurringSchedule.fixedRate("bad", DailyDigestTopic.class, "k", "v", Duration.ofNanos(500)))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void schedulerPreservesHeadersIsolatesBadRowsWithSavepointRacesThreeNodesAndPrunes() throws Exception {
        VardeScheduler.migrate(ext.dataSource());

        try (VardeScheduler s1 = new VardeScheduler(ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), ext::clockOffset, false);
             VardeScheduler s2 = new VardeScheduler(ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), ext::clockOffset, false);
             VardeScheduler s3 = new VardeScheduler(ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), ext::clockOffset, false)) {

            // H-E: Register schedule with custom headers
            s1.register(RecurringSchedule.fixedRate("hourly-report", DailyDigestTopic.class, "report-key", "run-digest", Duration.ofHours(1))
                .withHeaders(Map.of("tenant", "acme", "trace", "sched-1")));
            assertThat(s1.fireDueOnce()).isZero();

            // M-5: Inject a corrupt schedule row with an invalid timezone due BEFORE hourly-report -> must NOT block healthy sibling!
            try (Connection conn = ext.dataSource().getConnection();
                 Statement st = conn.createStatement()) {
                st.execute("""
                    INSERT INTO varde.schedule (
                        name, topic_name, identifier, cron_expr, zone_id, content_type, paused, next_fire_at, updated_at
                    ) VALUES (
                        'corrupt-sched', 'daily-digest', 'bad-id', '0 * * * *', 'Invalid/Zone', 'text/plain', false,
                        now() - interval '5 minutes', now()
                    )
                    """);
            }

            // Advance clock by 61 minutes (keeping node lease alive!) and race 3 schedulers concurrently -> strictly 1 healthy fire!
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

            ext.awaitIdle(DailyDigestTopic.class, Duration.ofSeconds(5));
            assertThat(handled).containsExactly("run-digest");
            assertThat(handledHeaders).hasSize(1);
            assertThat(handledHeaders.getFirst()).containsEntry("tenant", "acme").containsEntry("trace", "sched-1");

            // M-7: Prune removes corrupt-sched while keeping hourly-report
            assertThat(s1.pruneExcept(List.of("hourly-report"))).isEqualTo(1);

            // Pause prevents firing even when overdue
            s1.pause("hourly-report");
            ext.advanceClock(Duration.ofMinutes(120));
            assertThat(s1.fireDueOnce()).isZero();

            // Resume skips the hours that passed while paused and fires at the next one
            s1.resume("hourly-report");
            assertThat(s1.fireDueOnce()).isZero();
            ext.advanceClock(Duration.ofHours(1));
            assertThat(s1.fireDueOnce()).isEqualTo(1);
        }
    }
}
