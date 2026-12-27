package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.ForwardingTask;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.InternalTopicRegistrar;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end tests for {@link TopicExtension}: lifecycle & startup rollback, token-bucket rate
 * limiting, circuit breaking (CLOSED / OPEN / HALF_OPEN probe + wake), multi-gate narrowing and
 * reverse unwind, task & batch interceptor ordering inside observer scopes, and informational
 * health diagnostics.
 */
class TopicExtensionTest {

    static final TopicRef<String> EXT_LIFE_WORK_TOPIC = TopicRef.of("ext-life-work", String.class);
    interface ExtLifeWorkTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return EXT_LIFE_WORK_TOPIC; }
    }

    static final TopicRef<String> EXT_LIFE_PRODUCER_TOPIC = TopicRef.of("ext-life-producer", String.class);

    static final TopicRef<String> EXT_RATE_LIMITED_TOPIC = TopicRef.of("ext-rate-limited", String.class);
    interface ExtRateLimitedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return EXT_RATE_LIMITED_TOPIC; }
    }

    static final TopicRef<String> EXT_RATE_UNGATED_TOPIC = TopicRef.of("ext-rate-ungated", String.class);
    interface ExtRateUngatedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return EXT_RATE_UNGATED_TOPIC; }
    }

    static final TopicRef<String> EXT_CB_PAYMENTS_TOPIC = TopicRef.of("ext-cb-payments", String.class);
    interface ExtCbPaymentsTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return EXT_CB_PAYMENTS_TOPIC; }
    }

    static final TopicRef<String> EXT_GATE_COMPOSE_TOPIC = TopicRef.of("ext-gate-compose", String.class);
    interface ExtGateComposeTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return EXT_GATE_COMPOSE_TOPIC; }
    }

    static final TopicRef<String> EXT_INT_SINGLE_TOPIC = TopicRef.of("ext-int-single", String.class);
    interface ExtIntSingleTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return EXT_INT_SINGLE_TOPIC; }
    }

    static final TopicRef<String> EXT_INT_BATCH_TOPIC = TopicRef.of("ext-int-batch", String.class);
    interface ExtIntBatchTopic extends BatchTopicHandler<String> {
        @Override default TopicRef<String> topic() { return EXT_INT_BATCH_TOPIC; }
    }

    static final TopicRef<String> EXT_HEALTH_TOPIC = TopicRef.of("ext-health", String.class);

    static final TopicRef<String> EXT_FANIN_BRANCH_TOPIC = TopicRef.of("ext-fanin-branch", String.class);
    interface ExtFaninBranchTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return EXT_FANIN_BRANCH_TOPIC; }
    }

    static final TopicRef<String> EXT_FANIN_JOIN_TOPIC = TopicRef.of("ext-fanin-join", String.class);
    interface ExtFaninJoinTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return EXT_FANIN_JOIN_TOPIC; }
    }

    @Test
    void lifecycleRunsInOrderDrainsBeforeCloseAndUnwindsOnStartupFailure() throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        CountDownLatch handlerEntered = new CountDownLatch(1);
        CountDownLatch releaseHandler = new CountDownLatch(1);
        AtomicReference<@Nullable ExtensionContext> capturedCtx = new AtomicReference<>();

        TopicExtension ext1 = new TopicExtension() {
            @Override
            public String name() {
                return "ext-1";
            }

            @Override
            public void onStart(ExtensionContext context) {
                capturedCtx.set(context);
                events.add("start:1");
            }

            @Override
            public void onClose() {
                events.add("close:1");
            }
        };
        TopicExtension ext2 = new TopicExtension() {
            @Override
            public String name() {
                return "ext-2";
            }

            @Override
            public void onStart(ExtensionContext context) {
                events.add("start:2");
            }

            @Override
            public void onClose() {
                events.add("close:2");
            }
        };

        try (var db = EmbeddedVardePostgres.createDatabase()) {
            Varde varde = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .heartbeatInterval(Duration.ofMillis(200))
                .nodeLease(Duration.ofSeconds(2))
                .shutdownDrainTimeout(Duration.ofSeconds(5))
                .extension(ext1)
                .extension(ext2)
                .producerTopic(EXT_LIFE_PRODUCER_TOPIC)
                .handler(new ExtLifeWorkTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
                    }

                    @Override
                    public Decision handle(Task<String> task) throws Exception {
                        events.add("handler:enter");
                        handlerEntered.countDown();
                        releaseHandler.await(5, TimeUnit.SECONDS);
                        events.add("handler:exit");
                        return Decision.success();
                    }
                })
                .build();

            varde.start();
            ExtensionContext ctx = capturedCtx.get();
            assertThat(ctx).isNotNull();
            assertThat(ctx.dataSource()).isSameAs(db.dataSource());
            assertThat(ctx.nodeId()).isPositive();
            assertThat(ctx.workerTopics()).containsOnlyKeys(EXT_LIFE_WORK_TOPIC.name());
            assertThat(ctx.admin().topic(EXT_LIFE_WORK_TOPIC).stats()).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));

            varde.push(TaskDraft.of(EXT_LIFE_WORK_TOPIC, "k1", "v1"));
            assertThat(handlerEntered.await(5, TimeUnit.SECONDS)).isTrue();

            Thread closer = Thread.ofVirtual().start(varde::close);
            Thread.sleep(60);
            // Extensions must not close while the in-flight task is still draining
            assertThat(events).doesNotContain("close:2", "close:1");

            releaseHandler.countDown();
            closer.join(15_000);
            assertThat(closer.isAlive()).isFalse();

            assertThat(events).containsExactly("start:1", "start:2", "handler:enter", "handler:exit", "close:2", "close:1");

            // Startup failure in extension #2 must unwind extension #1 and leave engine stopped
            List<String> failEvents = new CopyOnWriteArrayList<>();
            Varde failing = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .heartbeatInterval(Duration.ofMillis(200))
                .nodeLease(Duration.ofSeconds(2))
                .extension(new TopicExtension() {
                    @Override
                    public String name() {
                        return "ok-ext";
                    }

                    @Override
                    public void onStart(ExtensionContext context) {
                        failEvents.add("start:ok");
                    }

                    @Override
                    public void onClose() {
                        failEvents.add("close:ok");
                    }
                })
                .extension(new TopicExtension() {
                    @Override
                    public String name() {
                        return "boom-ext";
                    }

                    @Override
                    public void onStart(ExtensionContext context) {
                        failEvents.add("start:boom");
                        throw new IllegalStateException("startup boom");
                    }

                    @Override
                    public void onClose() {
                        failEvents.add("close:boom");
                    }
                })
                .handler((ExtLifeWorkTopic) _ -> Decision.success())
                .build();

            assertThatThrownBy(failing::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("startup boom");
            assertThat(failing.isRunning()).isFalse();
            assertThat(failEvents).containsExactly("start:ok", "start:boom", "close:ok");
        }
    }

    @Test
    void onBeforeStartRegistersInternalTopicBeforeOnStartRuns() {
        List<String> order = new CopyOnWriteArrayList<>();
        List<String> handled = new CopyOnWriteArrayList<>();
        String driverTopic = "ext-driver-topic";

        TopicExtension driverExt = new TopicExtension() {
            @Override
            public String name() {
                return "driver-ext";
            }

            @Override
            public void onBeforeStart(InternalTopicRegistrar registrar) {
                order.add("beforeStart");
                registrar.register(InternalTopic.of(
                    driverTopic,
                    String.class,
                    TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build(),
                    task -> {
                        handled.add(task.identifier() + "=" + task.payload());
                        return Decision.success();
                    }
                ));
            }

            @Override
            public void onStart(ExtensionContext context) {
                order.add("start:" + context.workerTopics().containsKey(driverTopic));
            }
        };

        try (Harness h = Harness.start(b -> b.extension(driverExt))) {
            assertThat(order).containsExactly("beforeStart", "start:true");
            h.varde().push(TaskDraft.ofInternal(driverTopic, TypeRef.of(String.class), "d-1", "hello"));
            h.tester().drain(driverTopic, Duration.ofSeconds(10));
            assertThat(handled).containsExactly("d-1=hello");
        }
    }

    @Test
    void tokenBucketRateLimiterGatesClaimsRefundsUnusedPermitsAndDrainsOnVirtualClock() {
        TokenBucketExtension rateLimiter = new TokenBucketExtension(
            EXT_RATE_LIMITED_TOPIC.name(), 2, Duration.ofSeconds(10));
        List<String> handled = new CopyOnWriteArrayList<>();
        List<String> ungatedHandled = new CopyOnWriteArrayList<>();

        try (Harness h = Harness.start(b -> b
            .extension(rateLimiter)
            .handler(new ExtRateLimitedTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(4).batchSize(4).pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Decision handle(Task<String> task) {
                    handled.add(task.identifier());
                    return Decision.success();
                }
            })
            .handler(new ExtRateUngatedTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(4).batchSize(4).pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Decision handle(Task<String> task) {
                    ungatedHandled.add(task.identifier());
                    return Decision.success();
                }
            }))) {

            // Push 5 tasks: bucket capacity 2 / 10s -> batches of <= 2, last batch claims 1 of 2 and refunds 1 token
            for (int i = 1; i <= 5; i++) {
                h.varde().push(TaskDraft.of(EXT_RATE_LIMITED_TOPIC, "t-" + i, "p-" + i));
            }
            h.varde().push(TaskDraft.of(EXT_RATE_UNGATED_TOPIC, "u-1", "fast"));

            long t0 = System.nanoTime();
            VardeAdmin.TopicStats stats = h.tester().drain(EXT_RATE_LIMITED_TOPIC, Duration.ofSeconds(10));
            h.tester().awaitIdle(Duration.ofSeconds(5));
            Duration wallElapsed = Duration.ofNanos(System.nanoTime() - t0);

            assertThat(stats).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
            assertThat(handled).hasSize(5);
            assertThat(ungatedHandled).containsExactly("u-1");
            assertThat(wallElapsed).isLessThan(Duration.ofSeconds(10));
            assertThat(rateLimiter.maxSingleClaim()).isLessThanOrEqualTo(2);
            assertThat(rateLimiter.refundedTokens()).isGreaterThanOrEqualTo(1);
            // 5 tasks at 2 per 10s requires ~20s of virtual clock advancement (allowing a few ms of wall time)
            assertThat(h.clockOffset()).isGreaterThanOrEqualTo(Duration.ofSeconds(19));
        }
    }

    @Test
    void circuitBreakerOpensPausesClaimingProbesSingleTaskInHalfOpenAndRecovers() throws Exception {
        String paymentsName = EXT_CB_PAYMENTS_TOPIC.name();
        AtomicBoolean downstreamDown = new AtomicBoolean(true);
        List<String> succeeded = new CopyOnWriteArrayList<>();

        SimpleCircuitBreakerExtension cb = new SimpleCircuitBreakerExtension(
            paymentsName,
            2,
            Duration.ofSeconds(30)
        );

        try (Harness h = Harness.start(b -> b
            .extension(cb)
            .handler(new ExtCbPaymentsTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(2)
                        .batchSize(1)
                        .pollInterval(Duration.ofMillis(20))
                        .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(5), Duration.ofSeconds(30))
                            .attempts(5).withJitter(0.0));
                }

                @Override
                public Decision handle(Task<String> task) {
                    if (downstreamDown.get()) {
                        return Decision.retry(new DownstreamOutageException("503 upstream"));
                    }
                    succeeded.add(task.identifier());
                    return Decision.success();
                }
            }))) {

            // Push 5 tasks while downstream is down: first 2 fail -> CB trips OPEN, leaving remaining tasks ready
            for (int i = 1; i <= 5; i++) {
                h.varde().push(TaskDraft.of(EXT_CB_PAYMENTS_TOPIC, "pay-" + i, "amt-" + i));
            }

            h.tester().awaitIdle(Duration.ofSeconds(5));

            assertThat(cb.state()).isEqualTo(SimpleCircuitBreakerExtension.State.OPEN);
            VardeAdmin.TopicStats openStats = h.varde().admin().topic(EXT_CB_PAYMENTS_TOPIC).stats();
            // With concurrency(2) and threshold(2), up to 3 tasks may be claimed before the 2nd failure trips OPEN
            assertThat(openStats.ready()).isGreaterThanOrEqualTo(2);
            assertThat(openStats.active()).isZero();

            // Diagnostics report OPEN circuit without degrading VardeHealth.Status
            VardeHealth health = h.varde().health();
            assertThat(health.status()).isEqualTo(VardeHealth.Status.UP);
            assertThat(health.extensionDiagnostics())
                .containsEntry("circuit-breaker", Map.of(paymentsName, "OPEN"));

            // Incoming pushes while OPEN must NOT spam beforeClaim() (gate-defer ignores normal push wake-ups)
            int checksBeforePush = cb.beforeClaimCalls();
            for (int i = 6; i <= 10; i++) {
                h.varde().push(TaskDraft.of(EXT_CB_PAYMENTS_TOPIC, "pay-" + i, "amt-" + i));
            }
            Thread.sleep(100);
            assertThat(cb.beforeClaimCalls()).isEqualTo(checksBeforePush);

            // Downstream recovers -> drain() advances virtual clock past 30s open window,
            // probes with 1 task in HALF_OPEN, closes circuit, wakes workers, and completes all 10 tasks
            downstreamDown.set(false);
            VardeAdmin.TopicStats finalStats = h.tester().drain(EXT_CB_PAYMENTS_TOPIC, Duration.ofSeconds(10));

            assertThat(finalStats).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
            assertThat(cb.state()).isEqualTo(SimpleCircuitBreakerExtension.State.CLOSED);
            assertThat(cb.halfOpenProbeCount()).isGreaterThanOrEqualTo(1);
            assertThat(cb.maxHalfOpenClaimLimit()).isEqualTo(1);
            assertThat(succeeded).hasSize(10);
            assertThat(h.varde().health().extensionDiagnostics())
                .containsEntry("circuit-breaker", Map.of(paymentsName, "CLOSED"));
        }
    }

    @Test
    void claimGateCompositionNarrowsMaxTasksAndUnwindsInReverseOnDefer() {
        List<String> gateTrace = new CopyOnWriteArrayList<>();
        AtomicBoolean gate2ShouldDefer = new AtomicBoolean(true);
        AtomicInteger maxBatchSeenByGate2 = new AtomicInteger();
        List<String> handled = new CopyOnWriteArrayList<>();

        TopicExtension gateExt1 = new TopicExtension() {
            @Override
            public String name() {
                return "gate-1";
            }

            @Override
            public ClaimGate claimGate(String t, TopicOptions opts) {
                return new ClaimGate() {
                    @Override
                    public ClaimPermit beforeClaim(int maxTasks) {
                        gateTrace.add("g1:before:" + maxTasks);
                        return ClaimPermit.allow(3);
                    }

                    @Override
                    public void afterClaim(int allowed, int claimed) {
                        gateTrace.add("g1:after:" + allowed + ":" + claimed);
                    }
                };
            }
        };

        TopicExtension gateExt2 = new TopicExtension() {
            @Override
            public String name() {
                return "gate-2";
            }

            @Override
            public ClaimGate claimGate(String t, TopicOptions opts) {
                return new ClaimGate() {
                    @Override
                    public ClaimPermit beforeClaim(int maxTasks) {
                        maxBatchSeenByGate2.set(Math.max(maxBatchSeenByGate2.get(), maxTasks));
                        gateTrace.add("g2:before:" + maxTasks);
                        if (gate2ShouldDefer.compareAndSet(true, false)) {
                            return ClaimPermit.defer(Duration.ofSeconds(5));
                        }
                        return ClaimPermit.allow(2);
                    }

                    @Override
                    public void afterClaim(int allowed, int claimed) {
                        gateTrace.add("g2:after:" + allowed + ":" + claimed);
                    }
                };
            }
        };

        try (Harness h = Harness.start(b -> b
            .extension(gateExt1)
            .extension(gateExt2)
            .handler(new ExtGateComposeTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(10).batchSize(10).pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Decision handle(Task<String> task) {
                    handled.add(task.identifier());
                    return Decision.success();
                }
            }))) {

            h.varde().pushAll(List.of(
                TaskDraft.of(EXT_GATE_COMPOSE_TOPIC, "a", "1"),
                TaskDraft.of(EXT_GATE_COMPOSE_TOPIC, "b", "2")
            ));

            VardeAdmin.TopicStats stats = h.tester().drain(EXT_GATE_COMPOSE_TOPIC, Duration.ofSeconds(10));
            assertThat(stats).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
            assertThat(handled).containsExactlyInAnyOrder("a", "b");

            // Gate 1 narrowed 10 -> 3 before Gate 2 was ever called
            assertThat(maxBatchSeenByGate2.get()).isEqualTo(3);

            // On the first attempt, Gate 2 deferred -> Gate 1 was immediately unwound with claimed=0
            int deferUnwindIdx = gateTrace.indexOf("g1:after:3:0");
            assertThat(deferUnwindIdx).isGreaterThan(0);

            // On the claiming attempt, afterClaim ran in reverse order: g2:after:2:2 then g1:after:3:2
            int g2ClaimIdx = gateTrace.indexOf("g2:after:2:2");
            int g1ClaimIdx = gateTrace.indexOf("g1:after:3:2");
            assertThat(g2ClaimIdx).isGreaterThan(0);
            assertThat(g1ClaimIdx).isEqualTo(g2ClaimIdx + 1);
        }
    }

    @Test
    void taskAndBatchInterceptorsPreserveOrderRunInsideObserverScopeAndCanTransformDecisions() {
        List<String> singleOrder = new CopyOnWriteArrayList<>();
        List<String> batchOrder = new CopyOnWriteArrayList<>();
        ThreadLocal<@Nullable String> activeScope = new ThreadLocal<>();
        AtomicReference<@Nullable String> scopeSeenInInterceptor = new AtomicReference<>();
        AtomicInteger singleHandlerRuns = new AtomicInteger();
        AtomicInteger failuresOnSecondRun = new AtomicInteger(-1);

        VardeObserver scopeObserver = new VardeObserver() {
            @Override
            public PushScope openPushScope(String topic) {
                return PushScope.of(Map.of("reqId", "trace-42"));
            }

            @Override
            public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
                activeScope.set(systemMeta.get("reqId"));
                return activeScope::remove;
            }
        };

        TopicExtension outer = new TopicExtension() {
            @Override
            public String name() {
                return "outer";
            }

            @Override
            public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
                return (task, next) -> {
                    singleOrder.add("outer:before");
                    scopeSeenInInterceptor.set(activeScope.get());
                    Decision d = next.proceed();
                    singleOrder.add("outer:after");
                    return d;
                };
            }

            @Override
            public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
                return (batch, next) -> {
                    batchOrder.add("outer:before:" + batch.size());
                    Map<Long, Decision> res = next.proceed();
                    batchOrder.add("outer:after");
                    return res;
                };
            }
        };

        TopicExtension inner = new TopicExtension() {
            @Override
            public String name() {
                return "inner";
            }

            @Override
            public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
                return (task, next) -> {
                    singleOrder.add("inner:before");
                    try {
                        Decision d = next.proceed();
                        singleOrder.add("inner:after");
                        return d;
                    } catch (DownstreamOutageException e) {
                        // Transform exception into Decision.later so retry attempt count is NOT incremented
                        singleOrder.add("inner:later");
                        return Decision.later(Duration.ofSeconds(10));
                    }
                };
            }

            @Override
            public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
                return (batch, next) -> {
                    batchOrder.add("inner:before");
                    Map<Long, Decision> raw = next.proceed();
                    Map<Long, Decision> adjusted = new LinkedHashMap<>(raw);
                    for (Task<?> task : batch) {
                        if ("filter-me".equals(task.identifier())) {
                            adjusted.put(task.id(), Decision.filtered("intercepted"));
                        }
                    }
                    batchOrder.add("inner:after");
                    return adjusted;
                };
            }
        };

        try (Harness h = Harness.start(b -> b
            .observer(scopeObserver)
            .extension(outer)
            .extension(inner)
            .handler(new ExtIntSingleTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Decision handle(Task<String> task) {
                    int run = singleHandlerRuns.incrementAndGet();
                    singleOrder.add("handler:" + run);
                    if (run == 1) {
                        throw new DownstreamOutageException("defer me");
                    }
                    failuresOnSecondRun.set(task.failures());
                    return Decision.success();
                }
            })
            .handler(new ExtIntBatchTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(1).batchSize(5).pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Map<Long, Decision> handle(List<Task<String>> tasks) {
                    Map<Long, Decision> out = new LinkedHashMap<>();
                    for (Task<String> t : tasks) {
                        out.put(t.id(), Decision.success());
                    }
                    return out;
                }
            }))) {

            h.varde().push(TaskDraft.of(EXT_INT_SINGLE_TOPIC, "s-1", "hello"));
            h.varde().pushAll(List.of(
                TaskDraft.of(EXT_INT_BATCH_TOPIC, "keep-me", "ok"),
                TaskDraft.of(EXT_INT_BATCH_TOPIC, "filter-me", "skip")
            ));

            h.tester().drain(EXT_INT_SINGLE_TOPIC, Duration.ofSeconds(10));
            h.tester().drain(EXT_INT_BATCH_TOPIC, Duration.ofSeconds(10));

            assertThat(scopeSeenInInterceptor.get()).isEqualTo("trace-42");
            assertThat(failuresOnSecondRun.get()).isZero();
            assertThat(singleOrder).containsExactly(
                "outer:before", "inner:before", "handler:1", "inner:later", "outer:after",
                "outer:before", "inner:before", "handler:2", "inner:after", "outer:after"
            );

            assertThat(batchOrder).containsExactly("outer:before:2", "inner:before", "inner:after", "outer:after");
            VardeAssertions.assertThat(h.tester())
                .topic(EXT_INT_BATCH_TOPIC)
                    .task("filter-me").filteredWithReason("intercepted").andTopic()
                    .task("keep-me").succeeded();
        }
    }

    @Test
    void healthDiagnosticsAreInformationalAndTolerateFaultyExtensions() {
        try (Harness h = Harness.start(b -> b
            .extension(new TopicExtension() {
                @Override
                public String name() {
                    return "healthy-ext";
                }

                @Override
                public Map<String, String> diagnostics() {
                    return Map.of("ext-health", "throttled(10/s)");
                }
            })
            .extension(new TopicExtension() {
                @Override
                public String name() {
                    return "faulty-ext";
                }

                @Override
                public Map<String, String> diagnostics() {
                    throw new RuntimeException("diagnostics exploded");
                }
            })
            .topic(EXT_HEALTH_TOPIC, _ -> Decision.success()))) {

            VardeHealth health = h.varde().health();
            assertThat(health.status()).isEqualTo(VardeHealth.Status.UP);
            assertThat(health.extensionDiagnostics())
                .containsOnlyKeys("healthy-ext")
                .containsEntry("healthy-ext", Map.of("ext-health", "throttled(10/s)"));
        }
    }

    @Test
    void pushInsideOnCommitEnablesAtomicFanInAndSurvivesRollbackAndRedelivery() throws Exception {
        List<String> joinedPayloads = new CopyOnWriteArrayList<>();
        AtomicReference<@Nullable Long> joinParentId = new AtomicReference<>();
        AtomicReference<@Nullable Long> joinRootId = new AtomicReference<>();

        try (Harness h = Harness.start(b -> b
            .handler(new ExtFaninBranchTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(3).batchSize(1).pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Decision handle(Task<String> task) {
                    task.onCommit(conn -> {
                        try (PreparedStatement ps = conn.prepareStatement(
                            "UPDATE public.fanin_barrier SET remaining = remaining - 1 WHERE flow_id = ? RETURNING remaining")) {
                            ps.setString(1, task.payload());
                            try (ResultSet rs = ps.executeQuery()) {
                                if (rs.next() && rs.getInt(1) == 0) {
                                    task.push(EXT_FANIN_JOIN_TOPIC, task.payload(), "joined:" + task.payload());
                                }
                            }
                        }
                    });
                    return Decision.success();
                }
            })
            .handler(new ExtFaninJoinTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Decision handle(Task<String> task) {
                    joinedPayloads.add(task.payload());
                    joinParentId.set(task.parentId());
                    joinRootId.set(task.rootId());
                    return Decision.success();
                }
            }))) {

            try (var conn = h.dataSource().getConnection(); Statement st = conn.createStatement()) {
                st.execute("CREATE TABLE public.fanin_barrier (flow_id text PRIMARY KEY, remaining int NOT NULL)");
                st.execute("INSERT INTO public.fanin_barrier (flow_id, remaining) VALUES ('flow-1', 3)");
            }

            // Simulate pre-commit crash on every branch's first completion to verify rollback-safe hook pushes
            h.tester().deliverTwice(EXT_FANIN_BRANCH_TOPIC);

            h.varde().pushAll(List.of(
                TaskDraft.of(EXT_FANIN_BRANCH_TOPIC, "b-1", "flow-1"),
                TaskDraft.of(EXT_FANIN_BRANCH_TOPIC, "b-2", "flow-1"),
                TaskDraft.of(EXT_FANIN_BRANCH_TOPIC, "b-3", "flow-1")
            ));

            h.tester().drain(EXT_FANIN_BRANCH_TOPIC, Duration.ofSeconds(10));
            h.tester().drain(EXT_FANIN_JOIN_TOPIC, Duration.ofSeconds(10));

            assertThat(joinedPayloads).containsExactly("joined:flow-1");
            assertThat(joinParentId.get()).isNotNull();
            assertThat(joinRootId.get()).isEqualTo(joinParentId.get());
            VardeAssertions.assertThat(h.tester()).topic(EXT_FANIN_JOIN_TOPIC).wasPushed(1);

            try (var conn = h.dataSource().getConnection();
                 PreparedStatement ps = conn.prepareStatement("SELECT remaining FROM public.fanin_barrier WHERE flow_id = 'flow-1'");
                 ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isZero();
            }
        }
    }

    @Test
    void taskAndBatchInterceptorsCanDecorateTasksViaProceed() {
        List<String> singlePayloads = new CopyOnWriteArrayList<>();
        List<String> singleHeaders = new CopyOnWriteArrayList<>();
        List<String> batchPayloads = new CopyOnWriteArrayList<>();
        AtomicBoolean onCommitRan = new AtomicBoolean();

        TopicExtension decorator = new TopicExtension() {
            @Override
            public String name() {
                return "decorator";
            }

            @Override
            public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
                return (task, next) -> next.proceed(new ForwardingTask<String>() {
                    @Override
                    protected Task<?> delegate() {
                        return task;
                    }

                    @Override
                    public @Nullable String payload() {
                        return "wrapped:" + task.payload();
                    }

                    @Override
                    public Map<String, String> headers() {
                        Map<String, String> merged = new LinkedHashMap<>(task.headers());
                        merged.put("decorated", "yes");
                        return Map.copyOf(merged);
                    }
                });
            }

            @Override
            public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
                return (batch, next) -> {
                    List<Task<?>> wrapped = batch.stream()
                        .<Task<?>>map(task -> new ForwardingTask<String>() {
                            @Override
                            protected Task<?> delegate() {
                                return task;
                            }

                            @Override
                            public @Nullable String payload() {
                                return "batch-wrapped:" + task.payload();
                            }
                        })
                        .toList();
                    return next.proceed(wrapped);
                };
            }
        };

        try (Harness h = Harness.start(b -> b
            .extension(decorator)
            .handler(new ExtIntSingleTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Decision handle(Task<String> task) {
                    singlePayloads.add(String.valueOf(task.payload()));
                    singleHeaders.add(String.valueOf(task.headers().get("decorated")));
                    task.onCommit(conn -> onCommitRan.set(true));
                    return Decision.success();
                }
            })
            .handler(new ExtIntBatchTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(1).batchSize(5).pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Map<Long, Decision> handle(List<Task<String>> tasks) {
                    Map<Long, Decision> out = new LinkedHashMap<>();
                    for (Task<String> t : tasks) {
                        batchPayloads.add(String.valueOf(t.payload()));
                        out.put(t.id(), Decision.success());
                    }
                    return out;
                }
            })
        )) {
            h.varde().push(EXT_INT_SINGLE_TOPIC, "s-1", "hello");
            h.varde().pushAll(List.of(
                TaskDraft.of(EXT_INT_BATCH_TOPIC, "b-1", "one"),
                TaskDraft.of(EXT_INT_BATCH_TOPIC, "b-2", "two")
            ));

            h.tester().drain(EXT_INT_SINGLE_TOPIC, Duration.ofSeconds(10));
            h.tester().drain(EXT_INT_BATCH_TOPIC, Duration.ofSeconds(10));

            assertThat(singlePayloads).containsExactly("wrapped:hello");
            assertThat(singleHeaders).containsExactly("yes");
            assertThat(onCommitRan).isTrue();
            assertThat(batchPayloads).containsExactlyInAnyOrder("batch-wrapped:one", "batch-wrapped:two");
        }
    }

    @Test
    void extensionCanContributeObserverAndBatchContext() {
        interface ExtTagContext extends ClaimContext {
            String tag();
        }

        List<String> observedEvents = new CopyOnWriteArrayList<>();
        List<String> committedByContext = new CopyOnWriteArrayList<>();
        AtomicReference<@Nullable String> seenTag = new AtomicReference<>();
        AtomicBoolean otherTopicHasContext = new AtomicBoolean();

        TopicExtension bundle = new TopicExtension() {
            private volatile String nodeTag = "unset";

            @Override
            public String name() {
                return "observer-and-context";
            }

            @Override
            public boolean appliesTo(String topic, TopicOptions options) {
                return "ext-rate-limited".equals(topic);
            }

            @Override
            public void onStart(ExtensionContext context) {
                this.nodeTag = "node-" + context.nodeId();
            }

            @Override
            public VardeObserver observer() {
                return new VardeObserver() {
                    @Override
                    public void onEvent(TaskEvent event) {
                        if (event instanceof TaskEvent.Completed c) {
                            observedEvents.add("completed:" + c.topic() + ":" + c.run().identifier());
                        } else if (event instanceof TaskEvent.DeadLettered d) {
                            observedEvents.add("dead:" + d.topic() + ":" + d.run().identifier());
                        }
                    }
                };
            }

            @Override
            public ClaimContextRegistration<?> claimContext(String topic, TopicOptions options) {
                String tag = this.nodeTag;
                return ClaimContextRegistration.of(ExtTagContext.class, (t, tasks) -> new ExtTagContext() {
                    @Override
                    public String tag() {
                        return tag + ":" + t;
                    }

                    @Override
                    public void afterCommit(List<? extends Task<?>> succeeded) {
                        for (Task<?> task : succeeded) {
                            committedByContext.add(task.identifier());
                        }
                    }
                });
            }
        };

        try (Harness h = Harness.start(b -> b
            .extension(bundle)
            .handler(new ExtRateLimitedTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(1).batchSize(2).pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Decision handle(Task<String> task) {
                    seenTag.set(task.context(ExtTagContext.class).tag());
                    if ("fail-me".equals(task.identifier())) {
                        return Decision.deadLetter(new RuntimeException("boom"));
                    }
                    return Decision.success();
                }
            })
            .handler(new ExtRateUngatedTopic() {
                @Override
                public void configure(TopicOptions.Builder o) {
                    o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Decision handle(Task<String> task) {
                    otherTopicHasContext.set(task.findContext(ExtTagContext.class).isPresent());
                    return Decision.success();
                }
            })
        )) {
            h.varde().push(EXT_RATE_LIMITED_TOPIC, "ok-1", "a");
            h.varde().push(EXT_RATE_LIMITED_TOPIC, "fail-me", "b");
            h.varde().push(EXT_RATE_UNGATED_TOPIC, "other-1", "c");

            h.tester().drain(EXT_RATE_LIMITED_TOPIC, Duration.ofSeconds(10));
            h.tester().drain(EXT_RATE_UNGATED_TOPIC, Duration.ofSeconds(10));

            assertThat(seenTag.get()).startsWith("node-").endsWith(":ext-rate-limited");
            assertThat(otherTopicHasContext).isFalse();
            assertThat(committedByContext).containsExactly("ok-1");
            assertThat(observedEvents).contains(
                "completed:ext-rate-limited:ok-1",
                "dead:ext-rate-limited:fail-me",
                "completed:ext-rate-ungated:other-1"
            );
        }
    }

    // -----------------------------------------------------------------------
    // Lightweight per-test DB + movable-clock harness
    // -----------------------------------------------------------------------

    private static final class Harness implements AutoCloseable {
        private final EmbeddedVardePostgres.TestDatabase db;
        private final AtomicReference<Duration> clockOffset;
        private final Varde varde;
        private final VardeTester tester;

        private Harness(
            EmbeddedVardePostgres.TestDatabase db,
            AtomicReference<Duration> clockOffset,
            Varde varde,
            VardeTester tester
        ) {
            this.db = db;
            this.clockOffset = clockOffset;
            this.varde = varde;
            this.tester = tester;
        }

        static Harness start(Consumer<Varde.Builder> configure) {
            EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
            AtomicReference<Duration> clockOffset = new AtomicReference<>(Duration.ZERO);
            Varde.Builder builder = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .defaultRetention(io.github.khopland.varde.Retention.allOutcomes(Duration.ofDays(7)))
                .clockOffsetSupplier(clockOffset::get)
                .heartbeatInterval(Duration.ofMillis(200))
                .nodeLease(Duration.ofSeconds(2));
            configure.accept(builder);
            Varde varde = builder.build();
            VardeTester tester = VardeTester.of(List.of(varde), delta -> advanceClock(varde, clockOffset, delta));
            varde.start();
            return new Harness(db, clockOffset, varde, tester);
        }

        private static void advanceClock(
            Varde varde,
            AtomicReference<Duration> clockOffset,
            Duration delta
        ) {
            if (varde instanceof VardeEngine engine) {
                engine.testHooks().advanceSimulatedClock(delta, () -> clockOffset.updateAndGet(cur -> cur.plus(delta)));
            } else {
                clockOffset.updateAndGet(cur -> cur.plus(delta));
            }
        }

        Varde varde() {
            return varde;
        }

        VardeTester tester() {
            return tester;
        }

        Duration clockOffset() {
            return clockOffset.get();
        }

        javax.sql.DataSource dataSource() {
            return db.dataSource();
        }

        @Override
        public void close() {
            try {
                varde.close();
            } finally {
                db.close();
            }
        }
    }

    // -----------------------------------------------------------------------
    // Reference extensions used in tests above
    // -----------------------------------------------------------------------

    private static final class DownstreamOutageException extends RuntimeException {
        DownstreamOutageException(String message) {
            super(message);
        }
    }

    /** Minimal token-bucket rate limiter built purely on TopicExtension + ClaimGate. */
    private static final class TokenBucketExtension implements TopicExtension {
        private final String targetTopic;
        private final int capacity;
        private final Duration refillInterval;
        private final AtomicInteger maxClaimed = new AtomicInteger();
        private final AtomicInteger refunded = new AtomicInteger();
        private @Nullable InstantSource clock;
        private int tokens;
        private @Nullable Instant windowStart;

        TokenBucketExtension(String targetTopic, int capacity, Duration refillInterval) {
            this.targetTopic = targetTopic;
            this.capacity = capacity;
            this.refillInterval = refillInterval;
            this.tokens = capacity;
        }

        @Override
        public String name() {
            return "rate-limiter";
        }

        @Override
        public boolean appliesTo(String topic, TopicOptions options) {
            return targetTopic.equals(topic);
        }

        @Override
        public void onStart(ExtensionContext context) {
            this.clock = context.clock();
            this.windowStart = clock.instant();
        }

        @Override
        public ClaimGate claimGate(String topic, TopicOptions options) {
            return new ClaimGate() {
                @Override
                public synchronized ClaimPermit beforeClaim(int maxTasks) {
                    Instant now = clock.instant();
                    refillIfDue(now);
                    if (tokens <= 0) {
                        Duration wait = Duration.between(now, windowStart.plus(refillInterval));
                        return ClaimPermit.defer(wait.isNegative() ? Duration.ofMillis(1) : wait);
                    }
                    int granted = Math.min(maxTasks, tokens);
                    tokens -= granted;
                    return ClaimPermit.allow(granted);
                }

                @Override
                public synchronized void afterClaim(int allowed, int claimed) {
                    maxClaimed.accumulateAndGet(claimed, Math::max);
                    if (claimed < allowed) {
                        int unused = allowed - claimed;
                        tokens = Math.min(capacity, tokens + unused);
                        refunded.addAndGet(unused);
                    }
                }
            };
        }

        private void refillIfDue(Instant now) {
            if (!now.isBefore(windowStart.plus(refillInterval))) {
                tokens = capacity;
                windowStart = now;
            }
        }

        int maxSingleClaim() {
            return maxClaimed.get();
        }

        int refundedTokens() {
            return refunded.get();
        }
    }

    /** Minimal per-topic circuit breaker built purely on TopicExtension + ClaimGate + TaskInterceptor. */
    private static final class SimpleCircuitBreakerExtension implements TopicExtension {
        enum State { CLOSED, OPEN, HALF_OPEN }

        private final String targetTopic;
        private final int failureThreshold;
        private final Duration openDuration;
        private final AtomicInteger beforeClaimCount = new AtomicInteger();
        private final AtomicInteger halfOpenProbes = new AtomicInteger();
        private final AtomicInteger maxHalfOpenLimit = new AtomicInteger();

        private @Nullable ExtensionContext ctx;
        private State state = State.CLOSED;
        private int consecutiveFailures = 0;
        private @Nullable Instant openUntil;
        private boolean probeInFlight = false;

        SimpleCircuitBreakerExtension(String targetTopic, int failureThreshold, Duration openDuration) {
            this.targetTopic = targetTopic;
            this.failureThreshold = failureThreshold;
            this.openDuration = openDuration;
        }

        @Override
        public String name() {
            return "circuit-breaker";
        }

        @Override
        public boolean appliesTo(String topic, TopicOptions options) {
            return targetTopic.equals(topic);
        }

        @Override
        public void onStart(ExtensionContext context) {
            this.ctx = context;
        }

        @Override
        public ClaimGate claimGate(String topic, TopicOptions options) {
            return new ClaimGate() {
                @Override
                public ClaimPermit beforeClaim(int maxTasks) {
                    beforeClaimCount.incrementAndGet();
                    synchronized (SimpleCircuitBreakerExtension.this) {
                        Instant now = ctx.clock().instant();
                        if (state == State.OPEN) {
                            if (now.isBefore(openUntil)) {
                                return ClaimPermit.defer(Duration.between(now, openUntil));
                            }
                            state = State.HALF_OPEN;
                            probeInFlight = false;
                        }
                        if (state == State.HALF_OPEN) {
                            if (probeInFlight) {
                                return ClaimPermit.defer(Duration.ofMillis(100));
                            }
                            probeInFlight = true;
                            halfOpenProbes.incrementAndGet();
                            maxHalfOpenLimit.accumulateAndGet(1, Math::max);
                            return ClaimPermit.allow(1);
                        }
                        return ClaimPermit.allow(maxTasks);
                    }
                }

                @Override
                public void afterClaim(int allowed, int claimed) {
                    if (claimed == 0) {
                        synchronized (SimpleCircuitBreakerExtension.this) {
                            if (state == State.HALF_OPEN) {
                                probeInFlight = false;
                            }
                        }
                    }
                }
            };
        }

        @Override
        public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
            return (task, next) -> {
                Decision d = next.proceed();
                if (d instanceof Decision.Retry r && r.cause() instanceof DownstreamOutageException) {
                    recordFailure();
                } else if (d instanceof Decision.Success) {
                    recordSuccess();
                }
                return d;
            };
        }

        @Override
        public synchronized Map<String, String> diagnostics() {
            return Map.of(targetTopic, state.name());
        }

        private synchronized void recordFailure() {
            consecutiveFailures++;
            if (state == State.HALF_OPEN || consecutiveFailures >= failureThreshold) {
                state = State.OPEN;
                openUntil = ctx.clock().instant().plus(openDuration);
                probeInFlight = false;
            }
        }

        private void recordSuccess() {
            boolean woke = false;
            synchronized (this) {
                consecutiveFailures = 0;
                if (state != State.CLOSED) {
                    state = State.CLOSED;
                    openUntil = null;
                    probeInFlight = false;
                    woke = true;
                }
            }
            if (woke) {
                ctx.wakeTopic(targetTopic);
            }
        }

        synchronized State state() {
            return state;
        }

        int beforeClaimCalls() {
            return beforeClaimCount.get();
        }

        int halfOpenProbeCount() {
            return halfOpenProbes.get();
        }

        int maxHalfOpenClaimLimit() {
            return maxHalfOpenLimit.get();
        }
    }
}
