package io.github.khopland.varde;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

import io.github.khopland.varde.engine.TestDb;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

/**
 * Regression tests for public API validation, Topic draft builder parity, and TopicScope cross-engine
 * isolation.
 */
class PublicApiPolishTest {

    static final TopicRef<String> DEMO_TOPIC = TopicRef.of("demo", String.class);

    @Test
    void retryPolicyRejectsNaNAndInfinityForMultiplierAndJitter() {
        assertThatIllegalArgumentException().isThrownBy(() ->
            new RetryPolicy(Duration.ofSeconds(1), Double.NaN, Duration.ofSeconds(10), 0.2, 3, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new RetryPolicy(Duration.ofSeconds(1), Double.POSITIVE_INFINITY, Duration.ofSeconds(10), 0.2, 3, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new RetryPolicy(Duration.ofSeconds(1), Double.NEGATIVE_INFINITY, Duration.ofSeconds(10), 0.2, 3, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new RetryPolicy(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(10), Double.NaN, 3, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new RetryPolicy(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(10), Double.POSITIVE_INFINITY, 3, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new RetryPolicy(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(10), Double.NEGATIVE_INFINITY, 3, null));

        assertThatIllegalArgumentException().isThrownBy(() -> RetryPolicy.standard().withMultiplier(Double.NaN));
        assertThatIllegalArgumentException().isThrownBy(() -> RetryPolicy.standard().withMultiplier(Double.POSITIVE_INFINITY));
        assertThatIllegalArgumentException().isThrownBy(() -> RetryPolicy.standard().withJitter(Double.NaN));
        assertThatIllegalArgumentException().isThrownBy(() -> RetryPolicy.standard().withJitter(Double.POSITIVE_INFINITY));
    }

    @Test
    void decisionCompactConstructorsRejectNegativeDurations() {
        RuntimeException boom = new RuntimeException("boom");
        assertThatIllegalArgumentException().isThrownBy(() ->
            new Decision.Retry(boom, Duration.ofMillis(-1), true));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new Decision.Later(Duration.ofSeconds(-5)));

        // Zero and null retryAfter remain valid
        assertThat(new Decision.Retry(boom, Duration.ZERO, true).retryAfter()).isEqualTo(Duration.ZERO);
        assertThat(new Decision.Retry(boom, null, true).retryAfter()).isNull();
        assertThat(new Decision.Later(Duration.ZERO).delay()).isEqualTo(Duration.ZERO);
    }

    @Test
    void taskDraftAndVardeAdminRejectNullHeaderKeysAndValuesAndInvalidSelectors() {
        Map<String, String> nullKey = new HashMap<>();
        nullKey.put(null, "v");
        Map<String, String> nullValue = new HashMap<>();
        nullValue.put("k", null);

        assertThatNullPointerException().isThrownBy(() ->
            TaskDraft.builder(DEMO_TOPIC, "id-1").headers(nullKey));
        assertThatNullPointerException().isThrownBy(() ->
            TaskDraft.builder(DEMO_TOPIC, "id-1").headers(nullValue));

        assertThatIllegalArgumentException().isThrownBy(() ->
            new VardeAdmin.ManualTask("id-1", "json", null, nullKey, Insertion.APPEND, null, false, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new VardeAdmin.ManualTask("id-1", "json", null, nullValue, Insertion.APPEND, null, false, null));

        assertThatIllegalArgumentException().isThrownBy(() ->
            TaskSelector.builder("   "));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new TaskSelector("  ", null, null, null, null, null, null, null, null, null, null, null, 0, 0, Map.of(), 10));
        assertThatIllegalArgumentException().isThrownBy(() ->
            TaskSelector.builder("demo").afterTaskId(-1).limit(10).build());
        assertThatIllegalArgumentException().isThrownBy(() ->
            TaskSelector.builder("demo").headers(nullKey).limit(10).build());
        assertThatIllegalArgumentException().isThrownBy(() ->
            TaskSelector.builder("demo").headers(nullValue).limit(10).build());
        assertThatIllegalArgumentException().isThrownBy(() ->
            new TaskSelector("demo", null, null, null, null, null, null, null, null, null, null, null, 0, 0, nullValue, 10));
    }

    @Test
    void vardeBuilderRejectsBlankNodeNameAndNegativeShutdownDrainTimeout() {
        DataSource dummy = (DataSource) Proxy.newProxyInstance(
            DataSource.class.getClassLoader(), new Class<?>[]{DataSource.class}, (_, _, _) -> null);

        assertThatIllegalArgumentException().isThrownBy(() -> Varde.builder(dummy).nodeName(""));
        assertThatIllegalArgumentException().isThrownBy(() -> Varde.builder(dummy).nodeName("   "));
        assertThatIllegalArgumentException().isThrownBy(() ->
            Varde.builder(dummy).shutdownDrainTimeout(Duration.ofMillis(-1)));
        // Zero drain timeout is valid
        assertThat(Varde.builder(dummy).shutdownDrainTimeout(Duration.ZERO)).isNotNull();
    }

    @Test
    void connectionDraftBuilderAndTaskDraftBuilderSupportSuspendedParity() {
        Varde dummyVarde = (Varde) Proxy.newProxyInstance(
            Varde.class.getClassLoader(),
            new Class<?>[]{Varde.class},
            (proxy, method, args) -> {
                if ("topic".equals(method.getName())) {
                    @SuppressWarnings("unchecked")
                    TopicRef<String> ref = (TopicRef<String>) args[0];
                    return new Topic<>((Varde) proxy, ref.name(), ref.payloadType());
                }
                if ("on".equals(method.getName())) {
                    return Proxy.newProxyInstance(
                        Varde.Pusher.class.getClassLoader(), new Class<?>[]{Varde.Pusher.class}, (_, _, _) -> null);
                }
                return null;
            });
        Connection dummyConn = (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(), new Class<?>[]{Connection.class}, (_, _, _) -> null);
        @SuppressWarnings("unchecked")
        Task<String> dummyTask = (Task<String>) Proxy.newProxyInstance(
            Task.class.getClassLoader(), new Class<?>[]{Task.class}, (_, _, _) -> null);

        Topic<String> topic = dummyVarde.topic(DEMO_TOPIC);

        TaskDraft<String> connSuspended = topic.on(dummyConn).draft("c1", "p").suspended().build();
        assertThat(connSuspended.suspended()).isTrue();
        assertThat(connSuspended.suspendReason()).isNull();

        TaskDraft<String> connSuspendedReason = topic.on(dummyConn).draft("c2", "p").suspended("hold").build();
        assertThat(connSuspendedReason.suspended()).isTrue();
        assertThat(connSuspendedReason.suspendReason()).isEqualTo("hold");

        TaskDraft<String> taskSuspended = topic.from(dummyTask).draft("t1", "p").suspended().build();
        assertThat(taskSuspended.suspended()).isTrue();
        assertThat(taskSuspended.suspendReason()).isNull();

        TaskDraft<String> taskSuspendedReason = topic.from(dummyTask).draft("t2", "p").suspended("manual").build();
        assertThat(taskSuspendedReason.suspended()).isTrue();
        assertThat(taskSuspendedReason.suspendReason()).isEqualTo("manual");
    }

    @Test
    void topicScopeDoesNotSilentlyStageCrossEnginePushes() throws Exception {
        try (HikariDataSource ds = TestDb.createEmpty(8)) {
            CountDownLatch engineBDone = new CountDownLatch(1);
            CountDownLatch sourceDone = new CountDownLatch(1);
            AtomicReference<PushResult> crossPushResult = new AtomicReference<>();
            AtomicReference<String> engineBReceived = new AtomicReference<>();
            AtomicReference<Varde> engineBRef = new AtomicReference<>();

            TopicRef<String> crossTarget = TopicRef.of("cross.target", String.class);
            TopicRef<String> crossSource = TopicRef.of("cross.source", String.class);

            try (Varde engineB = Varde.builder(ds)
                    .schema("engine_b")
                    .heartbeatInterval(Duration.ofMillis(200))
                    .nodeLease(Duration.ofSeconds(2))
                    .topic(crossTarget, task -> {
                        engineBReceived.set(task.payload());
                        engineBDone.countDown();
                        return Decision.success();
                    })
                    .build();
                 Varde engineA = Varde.builder(ds)
                    .schema("engine_a")
                    .heartbeatInterval(Duration.ofMillis(200))
                    .nodeLease(Duration.ofSeconds(2))
                    .topic(crossSource, task -> {
                        // Inside engineA's handler, push through engineB.topic(...) -> must NOT stage onto engineA
                        PushResult res = engineBRef.get().topic(crossTarget).push("from-a", "hello-b");
                        crossPushResult.set(res);
                        sourceDone.countDown();
                        return Decision.success();
                    })
                    .build()) {
                engineBRef.set(engineB);
                engineB.start();
                engineA.start();

                engineA.topic(crossSource).push("src-1", "go");
                assertThat(engineBDone.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(sourceDone.await(5, TimeUnit.SECONDS)).isTrue();
                // Direct push onto engineB returned a real PushResult (not null staged result)
                assertThat(crossPushResult.get()).isNotNull();
                assertThat(engineBReceived.get()).isEqualTo("hello-b");
                // engineA never created cross.target in its own schema
                assertThat(engineA.admin().cluster().topics().stream().map(VardeAdmin.TopicInfo::name))
                    .doesNotContain("cross.target");
            }
        }
    }

    @Test
    void topicOptionsAndTaskDraftAreFinalClassesWithoutPublicConstructors() {
        assertThat(TopicOptions.class.isRecord()).isFalse();
        assertThat(java.lang.reflect.Modifier.isFinal(TopicOptions.class.getModifiers())).isTrue();
        assertThat(TopicOptions.class.getConstructors()).isEmpty();

        TopicOptions opts = TopicOptions.builder()
            .ordering(Ordering.FAIR)
            .concurrency(4)
            .maxConcurrencyPerKey(2)
            .executionTimeout(Duration.ofSeconds(10))
            .batchWait(Duration.ofSeconds(1))
            .build();
        TopicOptions copy = opts.toBuilder().build();
        assertThat(copy).isEqualTo(opts).hasSameHashCodeAs(opts);
        assertThat(opts.toString()).startsWith("TopicOptions[").contains("ordering=FAIR");
        assertThat(opts.toBuilder().concurrency(8).build()).isNotEqualTo(opts);

        assertThat(TaskDraft.class.isRecord()).isFalse();
        assertThat(java.lang.reflect.Modifier.isFinal(TaskDraft.class.getModifiers())).isTrue();
        assertThat(TaskDraft.class.getConstructors()).isEmpty();

        TaskDraft<String> draft = TaskDraft.builder(DEMO_TOPIC, "id-1")
            .payload("hello")
            .priority(5)
            .header("k", "v")
            .fairnessKey("tenant-1")
            .build();
        TaskDraft<String> draftCopy = draft.toBuilder().build();
        assertThat(draftCopy).isEqualTo(draft).hasSameHashCodeAs(draft);
        assertThat(draft.toString()).isEqualTo("TaskDraft[topic=demo, identifier=id-1, insertion=APPEND]");
        assertThat(draft.toBuilder().priority(6).build()).isNotEqualTo(draft);
    }

    @Test
    void taskDoesNotExposeTopicPushOverloads() {
        assertThat(java.util.Arrays.stream(Task.class.getMethods())
            .filter(m -> m.getName().equals("push") || m.getName().equals("replace") || m.getName().equals("coalesce"))
            .filter(m -> m.getParameterCount() > 0 && m.getParameterTypes()[0].equals(Topic.class)))
            .isEmpty();
    }

    @Test
    void retryPolicyAndSelectorAreFinalClassesWithoutPublicConstructors() {
        assertThat(RetryPolicy.class.isRecord()).isFalse();
        assertThat(java.lang.reflect.Modifier.isFinal(RetryPolicy.class.getModifiers())).isTrue();
        assertThat(RetryPolicy.class.getConstructors()).isEmpty();

        RetryPolicy retry = RetryPolicy.builder()
            .initialDelay(Duration.ofMillis(250))
            .multiplier(3.0)
            .maxDelay(Duration.ofSeconds(30))
            .jitter(0.1)
            .maxAttempts(6)
            .budget(Duration.ofMinutes(5))
            .deadLetterAt(IllegalArgumentException.class)
            .notCounting(IllegalStateException.class)
            .build();
        RetryPolicy retryCopy = retry.toBuilder().build();
        assertThat(retryCopy).isEqualTo(retry).hasSameHashCodeAs(retry);
        assertThat(retry.toString()).startsWith("RetryPolicy[").contains("maxAttempts=6");
        assertThat(retry.toBuilder().maxAttempts(7).build()).isNotEqualTo(retry);

        assertThat(TaskSelector.class.isRecord()).isFalse();
        assertThat(java.lang.reflect.Modifier.isFinal(TaskSelector.class.getModifiers())).isTrue();
        assertThat(TaskSelector.class.getConstructors()).isEmpty();

        TaskSelector selector = TaskSelector.builder(DEMO_TOPIC)
            .identifier("order-1")
            .header("k", "v")
            .limit(100)
            .build();
        TaskSelector selectorCopy = selector.toBuilder().build();
        assertThat(selectorCopy).isEqualTo(selector).hasSameHashCodeAs(selector);
        assertThat(selector.toString()).startsWith("TaskSelector[").contains("topic=demo");
        assertThat(selector.withAfterTaskId(42)).isNotEqualTo(selector);
    }

    @Test
    void evolvingPublicValueTypesAreFinalClassesWithoutPublicConstructorsAndSerializeWithJackson() throws Exception {
        java.util.List<Class<?>> types = java.util.List.of(
            Retention.class,
            VardeAdmin.ReviveOptions.class,
            VardeAdmin.ManualTask.class,
            VardeAdmin.QueuedTask.class,
            VardeAdmin.AttemptError.class,
            VardeAdmin.TopicInfo.class,
            VardeAdmin.TopicQueueSnapshot.class,
            VardeAdmin.TaskSummary.class,
            VardeAdmin.NodeInfo.class,
            VardeHealth.class,
            Diagnosis.Finding.class,
            io.github.khopland.varde.extension.PoolUsage.class
        );
        for (Class<?> type : types) {
            assertThat(type.isRecord()).as("%s should not be a record", type.getName()).isFalse();
            assertThat(java.lang.reflect.Modifier.isFinal(type.getModifiers()))
                .as("%s should be final", type.getName()).isTrue();
            assertThat(type.getConstructors())
                .as("%s should have no public constructors", type.getName()).isEmpty();
        }

        Retention retention = Retention.defaults()
            .withSucceeded(Duration.ofDays(3))
            .withDeadLetters(Duration.ofDays(90));
        Retention retentionCopy = Retention.defaults()
            .withSucceeded(Duration.ofDays(3))
            .withDeadLetters(Duration.ofDays(90));
        assertThat(retentionCopy).isEqualTo(retention).hasSameHashCodeAs(retention);
        assertThat(retention.toString()).startsWith("Retention[").contains("succeeded=PT72H");
        assertThat(retention.withDiscarded(Duration.ofDays(30))).isNotEqualTo(retention);

        tools.jackson.databind.json.JsonMapper mapper = tools.jackson.databind.json.JsonMapper.builder().build();
        java.time.Instant now = java.time.Instant.parse("2026-01-01T00:00:00Z");

        var retentionJson = mapper.readTree(mapper.writeValueAsString(retention));
        assertThat(retentionJson.has("succeeded")).isTrue();
        assertThat(retentionJson.has("filtered")).isTrue();
        assertThat(retentionJson.has("cancelled")).isTrue();
        assertThat(retentionJson.has("expired")).isTrue();
        assertThat(retentionJson.has("discarded")).isTrue();
        assertThat(retentionJson.has("deadLetters")).isTrue();
        assertThat(retentionJson.has("longestOutcome")).isFalse();

        VardeAdmin.TopicInfo topicInfo = VardeAdmin.TopicInfo.builder("orders", Ordering.FIFO, retention)
            .processingLocally(true)
            .laneBlocking(LaneBlocking.ON_DEAD_LETTER)
            .build();
        var topicInfoJson = mapper.readTree(mapper.writeValueAsString(topicInfo));
        assertThat(topicInfoJson.get("name").asString()).isEqualTo("orders");
        assertThat(topicInfoJson.get("retention").has("succeeded")).isTrue();
        assertThat(topicInfoJson.has("paused")).isFalse();

        VardeAdmin.TaskSummary summary = VardeAdmin.TaskSummary.builder(1L, "orders", "k", "succeeded", now)
            .lastError("ok")
            .build();
        var summaryJson = mapper.readTree(mapper.writeValueAsString(summary));
        assertThat(summaryJson.get("taskId").asLong()).isEqualTo(1L);
        assertThat(summaryJson.get("lastError").asString()).isEqualTo("ok");
        assertThat(summaryJson.has("detail")).isFalse();

        VardeHealth health = VardeHealth.builder(VardeHealth.Status.UP).nodeId(7L).running(true).build();
        var healthJson = mapper.readTree(mapper.writeValueAsString(health));
        assertThat(healthJson.get("status").asString()).isEqualTo("UP");
        assertThat(healthJson.get("nodeId").asLong()).isEqualTo(7L);

        Diagnosis.Finding finding = Diagnosis.Finding.builder(Diagnosis.Problem.BACKLOG, "msg", "adv")
            .topic("orders")
            .build();
        var findingJson = mapper.readTree(mapper.writeValueAsString(finding));
        assertThat(findingJson.get("problem").asString()).isEqualTo("BACKLOG");
        assertThat(findingJson.get("topic").asString()).isEqualTo("orders");

        VardeAdmin.QueuedTask queued = VardeAdmin.QueuedTask.builder(2L, "orders", "k", VardeAdmin.QueueState.READY, now, now)
            .priority(3)
            .build();
        assertThat(mapper.readTree(mapper.writeValueAsString(queued)).get("taskId").asLong()).isEqualTo(2L);

        VardeAdmin.AttemptError attemptError = VardeAdmin.AttemptError.builder(1, now, VardeAdmin.AttemptKind.RETRY)
            .error("boom")
            .build();
        assertThat(mapper.readTree(mapper.writeValueAsString(attemptError)).get("attempt").asInt()).isEqualTo(1);

        VardeAdmin.TopicQueueSnapshot snapshot = VardeAdmin.TopicQueueSnapshot.builder("orders", now).ready(5).build();
        assertThat(mapper.readTree(mapper.writeValueAsString(snapshot)).get("ready").asLong()).isEqualTo(5L);

        VardeAdmin.NodeInfo node = VardeAdmin.NodeInfo.builder(1L, "n1", now, now, now).alive(true).build();
        assertThat(mapper.readTree(mapper.writeValueAsString(node)).get("name").asString()).isEqualTo("n1");

        VardeAdmin.ReviveOptions reviveOpts = VardeAdmin.ReviveOptions.atRate(5.0, 2).withStartAt(now);
        assertThat(mapper.readTree(mapper.writeValueAsString(reviveOpts)).get("burst").asInt()).isEqualTo(2);

        VardeAdmin.ManualTask manual = VardeAdmin.ManualTask.builder("id-1").contentType("json").build();
        assertThat(mapper.readTree(mapper.writeValueAsString(manual)).get("identifier").asString()).isEqualTo("id-1");
    }

    @Test
    void coreInterfaceMethodsAreAbstractRatherThanDefaultUnsupportedStubs() throws Exception {
        assertThat(Varde.class.getMethod("batches").isDefault()).isFalse();
        assertThat(Varde.Pusher.class.getMethod("batches").isDefault()).isFalse();
        assertThat(TopicAdmin.class.getMethod("deadLetterGroups", int.class).isDefault()).isFalse();
        assertThat(TaskAdmin.class.getMethod("revive", VardeAdmin.ReviveOptions.class).isDefault()).isFalse();
    }

    @Test
    void topicHandlerAndBatchTopicHandlerStaticFactoriesBindTopicOptionsAndHandler() throws Exception {
        @SuppressWarnings("unchecked")
        Task<String> dummyTask = (Task<String>) Proxy.newProxyInstance(
            Task.class.getClassLoader(), new Class<?>[]{Task.class}, (_, _, _) -> null);

        TopicHandler<String> simple = TopicHandler.of(DEMO_TOPIC, _ -> Decision.success("ok"));
        assertThat(simple.topic()).isEqualTo(DEMO_TOPIC);
        TopicOptions.Builder simpleOpts = TopicOptions.builder();
        simple.configure(simpleOpts);
        assertThat(simpleOpts.build()).isEqualTo(TopicOptions.defaults());
        assertThat(simple.handle(dummyTask)).isEqualTo(Decision.success("ok"));

        TopicHandler<String> configured = TopicHandler.of(
            DEMO_TOPIC,
            opts -> opts.concurrency(4).batchSize(20),
            _ -> Decision.filtered("skip")
        );
        assertThat(configured.topic()).isEqualTo(DEMO_TOPIC);
        TopicOptions.Builder configuredOpts = TopicOptions.builder();
        configured.configure(configuredOpts);
        assertThat(configuredOpts.build().concurrency()).isEqualTo(4);
        assertThat(configuredOpts.build().batchSize()).isEqualTo(20);
        assertThat(configured.handle(dummyTask)).isEqualTo(Decision.filtered("skip"));

        BatchHandler<String> rawBatch = _ -> Map.of(1L, Decision.success());
        BatchTopicHandler<String> simpleBatch = BatchTopicHandler.of(DEMO_TOPIC, rawBatch);
        assertThat(simpleBatch.topic()).isEqualTo(DEMO_TOPIC);
        TopicOptions.Builder simpleBatchOpts = TopicOptions.builder();
        simpleBatch.configure(simpleBatchOpts);
        assertThat(simpleBatchOpts.build()).isEqualTo(TopicOptions.defaults());
        assertThat(simpleBatch.handle(java.util.List.of(dummyTask))).containsEntry(1L, Decision.success());
        assertThat(simpleBatch.asBatchHandler()).isSameAs(rawBatch);

        BatchTopicHandler<String> configuredBatch = BatchTopicHandler.of(
            DEMO_TOPIC,
            opts -> opts.ordering(Ordering.SINGULAR).batchSize(50),
            _ -> Map.of(2L, Decision.cancelled())
        );
        assertThat(configuredBatch.topic()).isEqualTo(DEMO_TOPIC);
        TopicOptions.Builder configuredBatchOpts = TopicOptions.builder();
        configuredBatch.configure(configuredBatchOpts);
        assertThat(configuredBatchOpts.build().ordering()).isEqualTo(Ordering.SINGULAR);
        assertThat(configuredBatchOpts.build().batchSize()).isEqualTo(50);
        assertThat(configuredBatch.handle(java.util.List.of(dummyTask))).containsEntry(2L, Decision.cancelled());
    }

    @Test
    void vardeBuilderDoesNotExposeProcessingEnabled() {
        assertThat(java.util.Arrays.stream(Varde.Builder.class.getMethods())
            .filter(m -> m.getName().equals("processingEnabled")))
            .isEmpty();
    }

    @Test
    void vardeDraftAndPusherTopicRefShortcutsBuildExpectedDraftsAndValidateTopic() {
        TopicRef<Void> keyTopic = TopicRef.keyOnly("demo-key");
        AtomicReference<TaskDraft<?>> lastDraft = new AtomicReference<>();
        PushResult fakeResult = new PushResult(1L, PushResult.Status.ENQUEUED);

        Varde.Pusher pusher = new Varde.Pusher() {
            @Override
            public <T> PushResult push(TaskDraft<T> draft) {
                lastDraft.set(draft);
                return fakeResult;
            }

            @Override
            public <T> java.util.List<PushResult> pushAll(java.util.List<TaskDraft<T>> drafts) {
                return java.util.List.of();
            }

            @Override
            public int cancelPending(String topicName, String identifier) {
                return 0;
            }

            @Override
            public <S> int signal(SignalRef<S> signal, String identifier, S value) {
                return 0;
            }

            @Override
            public Batches batches() {
                throw new UnsupportedOperationException();
            }

            @Override
            public void afterCommit() {}
        };

        assertThat(pusher.push(DEMO_TOPIC, "id-1", "p1")).isSameAs(fakeResult);
        assertThat(lastDraft.get()).isEqualTo(TaskDraft.of(DEMO_TOPIC, "id-1", "p1"));

        assertThat(pusher.push(keyTopic, "k-1")).isSameAs(fakeResult);
        assertThat(lastDraft.get()).isEqualTo(TaskDraft.of(keyTopic, "k-1"));

        assertThat(pusher.replace(DEMO_TOPIC, "id-2", "p2")).isSameAs(fakeResult);
        assertThat(lastDraft.get()).isEqualTo(TaskDraft.builder(DEMO_TOPIC, "id-2").payload("p2").replace().build());

        assertThat(pusher.replace(keyTopic, "k-2")).isSameAs(fakeResult);
        assertThat(lastDraft.get()).isEqualTo(TaskDraft.builder(keyTopic, "k-2").replace().build());

        assertThat(pusher.coalesce(DEMO_TOPIC, "id-3", "p3")).isSameAs(fakeResult);
        assertThat(lastDraft.get()).isEqualTo(TaskDraft.builder(DEMO_TOPIC, "id-3").payload("p3").coalesce().build());

        assertThat(pusher.coalesce(keyTopic, "k-3")).isSameAs(fakeResult);
        assertThat(lastDraft.get()).isEqualTo(TaskDraft.builder(keyTopic, "k-3").coalesce().build());

        java.util.function.BinaryOperator<String> merger = (a, b) -> (a != null ? a : "") + "+" + (b != null ? b : "");
        assertThat(pusher.coalesce(DEMO_TOPIC, "id-3m", "p3m", merger)).isSameAs(fakeResult);
        assertThat(lastDraft.get()).isEqualTo(TaskDraft.builder(DEMO_TOPIC, "id-3m").payload("p3m").coalesce(merger).build());

        assertThat(pusher.draft(DEMO_TOPIC, "id-4m", "p4m").header("h", "v").coalesce(merger)).isSameAs(fakeResult);
        assertThat(lastDraft.get()).isEqualTo(
            TaskDraft.builder(DEMO_TOPIC, "id-4m").payload("p4m").header("h", "v").coalesce(merger).build());

        assertThat(pusher.draft(DEMO_TOPIC, "id-4").payload("p4").header("h", "v").delay(Duration.ofSeconds(5)).push())
            .isSameAs(fakeResult);
        assertThat(lastDraft.get()).isEqualTo(
            TaskDraft.builder(DEMO_TOPIC, "id-4").payload("p4").header("h", "v").delay(Duration.ofSeconds(5)).build());

        assertThat(pusher.draft(DEMO_TOPIC, "id-5", "p5").dedupKey("dk-5").push()).isSameAs(fakeResult);
        assertThat(lastDraft.get()).isEqualTo(
            TaskDraft.builder(DEMO_TOPIC, "id-5").payload("p5").dedupKey("dk-5").build());

        assertThat(pusher.draft(keyTopic, "k-4").header("k", "v").coalesce()).isSameAs(fakeResult);
        assertThat(lastDraft.get()).isEqualTo(
            TaskDraft.builder(keyTopic, "k-4").header("k", "v").coalesce().build());

        assertThatNullPointerException().isThrownBy(() -> pusher.push(null, "id-1", "p"));
        assertThatNullPointerException().isThrownBy(() -> pusher.push(null, "id-1"));
        assertThatNullPointerException().isThrownBy(() -> pusher.replace(null, "id-1", "p"));
        assertThatNullPointerException().isThrownBy(() -> pusher.replace(null, "id-1"));
        assertThatNullPointerException().isThrownBy(() -> pusher.coalesce(null, "id-1", "p"));
        assertThatNullPointerException().isThrownBy(() -> pusher.coalesce(null, "id-1"));
        assertThatNullPointerException().isThrownBy(() -> pusher.coalesce(null, "id-1", "p", merger));
        assertThatNullPointerException().isThrownBy(() -> pusher.coalesce(DEMO_TOPIC, "id-1", "p", null));
        assertThatNullPointerException().isThrownBy(() -> pusher.draft(DEMO_TOPIC, "id-1", "p").coalesce(null));
        assertThatNullPointerException().isThrownBy(() -> pusher.draft(null, "id-1"));
        assertThatNullPointerException().isThrownBy(() -> pusher.draft(null, "id-1", "p"));
    }
}
