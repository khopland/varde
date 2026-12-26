package io.github.khopland.varde.spring.test;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeAssertions;
import io.github.khopland.varde.junit.VardeTestClock;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.spring.VardeProperties;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code @VardeTest} with zero configuration: embedded Postgres, movable clock, auto-wired
 * {@link VardeTester}, and per-test reset. Methods run in a fixed order so the early ones leave
 * every kind of state behind and the later ones prove {@code reset()} removed it, all within one
 * cached context and without {@code @DirtiesContext}.
 */
@SpringBootTest(classes = VardeTestEmbeddedPostgresTest.App.class)
@VardeTest
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class VardeTestEmbeddedPostgresTest {

    static final Map<String, AtomicInteger> WORK_CALLS = new ConcurrentHashMap<>();
    static final List<String> NEXT_HANDLED = new CopyOnWriteArrayList<>();
    static final List<String> TICKS = new CopyOnWriteArrayList<>();
    static final Set<ApplicationContext> CONTEXTS = ConcurrentHashMap.newKeySet();
    static final Set<Long> NODE_IDS = ConcurrentHashMap.newKeySet();

    private abstract static class FastHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.concurrency(2).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    @VardeName("vt-work")
    static class WorkHandler extends FastHandler {
        @Override
        public Decision handle(Task<String> task) {
            int calls = WORK_CALLS.computeIfAbsent(task.identifier(), _ -> new AtomicInteger()).incrementAndGet();
            return switch (String.valueOf(task.payload())) {
                case "retry-once" -> calls == 1
                    ? Decision.retryAfter(Duration.ofMinutes(30), new IllegalStateException("flaky"))
                    : Decision.success();
                case "dead" -> Decision.deadLetter(new IllegalStateException("doomed"));
                case "push-next" -> {
                    task.push(NextHandler.class, task.identifier(), "from:" + task.identifier());
                    yield Decision.success();
                }
                default -> Decision.success();
            };
        }
    }

    @VardeName("vt-next")
    static class NextHandler extends FastHandler {
        @Override
        public Decision handle(Task<String> task) {
            NEXT_HANDLED.add(String.valueOf(task.payload()));
            return Decision.success();
        }
    }

    @VardeName("vt-tick")
    static class TickHandler extends FastHandler {
        @Override
        public Decision handle(Task<String> task) {
            TICKS.add(String.valueOf(task.payload()));
            return Decision.success();
        }
    }

    @Autowired ApplicationContext context;
    @Autowired Varde varde;
    @Autowired VardeTester tester;
    @Autowired VardeTestClock clock;
    @Autowired VardeProperties properties;
    @Autowired DataSource dataSource;
    @Autowired JdbcTemplate jdbc;

    @BeforeEach
    void cleanSlate() {
        CONTEXTS.add(context);
        NODE_IDS.add(((VardeEngine) varde).nodeId());
        assertThat(CONTEXTS).as("one cached context for every test method").hasSize(1);
        assertThat(NODE_IDS).as("one running node for every test method").hasSize(1);

        VardeAdmin admin = varde.admin();
        for (Class<? extends TopicHandler<String>> topic : List.of(WorkHandler.class, NextHandler.class, TickHandler.class)) {
            assertThat(admin.topic(topic).stats()).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
            assertThat(admin.topic(topic).recentOutcomes(10)).isEmpty();
        }
        assertThat(admin.cluster().topics()).noneMatch(VardeAdmin.TopicInfo::paused);
        assertThat(tester.captured()).isEmpty();
        assertThat(clock.get()).isZero();
        assertThat(varde.isRunning()).isTrue();
        assertThat(((VardeEngine) varde).isHealthy()).isTrue();
        // Recurring schedule was recomputed from real time, not left at the advanced clock
        Timestamp nextFire = jdbc.queryForObject(
            "SELECT next_fire_at FROM varde.schedule WHERE name = 'vt-hourly'", Timestamp.class);
        assertThat(nextFire.toInstant()).isBetween(Instant.now().plusSeconds(3500), Instant.now().plusSeconds(3700));

        WORK_CALLS.clear();
        NEXT_HANDLED.clear();
        TICKS.clear();
    }

    @Test
    @Order(1)
    void embeddedPostgresAndFastTestDefaultsAreApplied() {
        assertThat(context.containsBean("vardeTestDatabase")).isTrue();
        assertThat(context.getBean(EmbeddedVardePostgres.TestDatabase.class).dataSource()).isSameAs(dataSource);
        assertThat(properties.getHeartbeatInterval()).isEqualTo(Duration.ofMillis(200));
        assertThat(properties.getNodeLease()).isEqualTo(Duration.ofSeconds(2));
        assertThat(tester.hasMovableClock()).isTrue();
    }

    @Test
    @Order(2)
    void drainAdvancesTheClockPastDelaysAndRetryBackoffs() {
        long t0 = System.nanoTime();
        varde.push(TaskDraft.builder(WorkHandler.class, "delayed").payload("ok").delay(Duration.ofHours(2)).build());
        varde.push(TaskDraft.of(WorkHandler.class, "flaky", "retry-once"));

        assertThat(tester.drain(WorkHandler.class)).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));

        assertThat(WORK_CALLS.get("delayed").get()).isEqualTo(1);
        assertThat(WORK_CALLS.get("flaky").get()).isEqualTo(2);
        // The delay counts from the push; the clock covers it minus the real time that already passed
        assertThat(clock.get()).isGreaterThan(Duration.ofMinutes(119));
        assertThat(Duration.ofNanos(System.nanoTime() - t0)).isLessThan(Duration.ofSeconds(10));
        assertThat(varde.admin().topic(WorkHandler.class).recentOutcomes(10)).hasSize(2);
    }

    @Test
    @Order(3)
    void leavesEveryKindOfStateBehind() {
        // dead letter
        varde.push(TaskDraft.of(WorkHandler.class, "doomed", "dead"));
        tester.drain(WorkHandler.class);
        VardeAssertions.assertThat(tester).topic(WorkHandler.class).hasDeadLetters(1);
        // completed outcome + captured downstream push left queued on a paused topic
        varde.admin().topic(NextHandler.class).pause();
        varde.push(TaskDraft.of(WorkHandler.class, "fan-out", "push-next"));
        tester.drain(WorkHandler.class);
        VardeAssertions.assertThat(tester).topic(NextHandler.class).isPaused().hasReady(1);
        // scheduled far in the future
        varde.push(TaskDraft.builder(WorkHandler.class, "later").payload("ok").delay(Duration.ofDays(3)).build());
        // deliverTwice left switched on, clock moved, recurring schedule fired
        tester.deliverTwice(WorkHandler.class);
        tester.advanceClock(Duration.ofHours(1).plusMinutes(1));
        tester.drain(TickHandler.class);
        assertThat(TICKS).containsExactly("tick");
        assertThat(tester.captured()).isNotEmpty();
        assertThat(clock.get()).isGreaterThan(Duration.ofHours(1));
    }

    @Test
    @Order(4)
    void resetLeftNoDeliverTwiceStateAndTheNodeKeepsItsLease() throws Exception {
        varde.push(TaskDraft.of(WorkHandler.class, "once", "ok"));
        tester.drain(WorkHandler.class);
        assertThat(WORK_CALLS.get("once").get()).as("deliverTwice must not leak across tests").isEqualTo(1);

        // Several heartbeats after the clock jumped back: the node is still alive, not fenced
        Thread.sleep(700);
        assertThat(((VardeEngine) varde).isHealthy()).isTrue();
        Integer live = jdbc.queryForObject(
            "SELECT count(*) FROM varde.node WHERE id = ? AND stopped_at IS NULL AND expires_at > now()",
            Integer.class, ((VardeEngine) varde).nodeId());
        assertThat(live).isEqualTo(1);
    }

    @Test
    @Order(5)
    void drainOnlyAndClaimOnlyIsolateOnePipelineStage() {
        // Manual processing keeps every topic held once drainOnly/claimOnly return, so the queued
        // downstream task can be asserted without racing the next topic's background workers.
        tester.setManualProcessing(true);
        try {
            varde.push(TaskDraft.of(WorkHandler.class, "stage", "push-next"));
            tester.drainOnly(WorkHandler.class);
            assertThat(NEXT_HANDLED).isEmpty();
            VardeAssertions.assertThat(tester).topic(NextHandler.class)
                .hasReady(1)
                .wasPushed(1)
                .pushedPayloads().containsExactly("from:stage");

            try (VardeTester.Hold _ = tester.claimOnly(WorkHandler.class)) {
                varde.push(TaskDraft.of(WorkHandler.class, "stage-2", "push-next"));
                tester.drain(WorkHandler.class);
                assertThat(NEXT_HANDLED).doesNotContain("from:stage-2");
                VardeAssertions.assertThat(tester).topic(NextHandler.class)
                    .pushedPayloads().containsExactly("from:stage", "from:stage-2");
            }
            VardeAssertions.assertThat(tester).topic(NextHandler.class).hasReady(2);
            tester.drain(NextHandler.class);
            assertThat(NEXT_HANDLED).containsExactlyInAnyOrder("from:stage", "from:stage-2");
        } finally {
            tester.setManualProcessing(false);
        }
    }

    @Test
    @Order(6)
    void deliverTwiceRunsTheHandlerTwiceButCommitsOnce() {
        tester.deliverTwice(WorkHandler.class);
        varde.push(TaskDraft.of(WorkHandler.class, "twice", "push-next"));
        tester.drainOnly(WorkHandler.class);
        assertThat(WORK_CALLS.get("twice").get()).isEqualTo(2);
        VardeAssertions.assertThat(tester).topic(NextHandler.class).wasPushed(1);
        assertThat(varde.admin().topic(WorkHandler.class).recentOutcomes(10)).hasSize(1);
    }

    @Test
    @Order(7)
    void advancingTheClockFiresRecurringSchedules() {
        tester.advanceClock(Duration.ofMinutes(30));
        tester.drain(TickHandler.class);
        assertThat(TICKS).isEmpty();

        tester.advanceClock(Duration.ofMinutes(31));
        tester.drain(TickHandler.class);
        assertThat(TICKS).containsExactly("tick");

        tester.advanceClock(Duration.ofHours(1));
        tester.drain(TickHandler.class);
        assertThat(TICKS).containsExactly("tick", "tick");
    }

    @SpringBootApplication
    static class App {

        @Bean
        WorkHandler workHandler() {
            return new WorkHandler();
        }

        @Bean
        NextHandler nextHandler() {
            return new NextHandler();
        }

        @Bean
        TickHandler tickHandler() {
            return new TickHandler();
        }

        @Bean
        RecurringSchedule<String> hourly() {
            return RecurringSchedule.fixedRate("vt-hourly", TickHandler.class, "tick", "tick", Duration.ofHours(1));
        }
    }
}
