package io.github.khopland.varde.junit;

import static io.github.khopland.varde.junit.VardeAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.ExportOptions;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Signal;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskExport;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

/**
 * End-to-end tests for one-click "time-travel" dead-letter repro bundles:
 * {@code VardeAdmin.exportTask} -> {@code TestTask.fromExport} and {@code VardeTester.seedExport}.
 */
class ReproBundleTest {

    record OrderPayload(String orderId, int amountCents) {}

    record ChargeReceipt(String chargeId, int amountCents) {}

    record PaymentSignal(String gatewayRef) {}

    static final TopicRef<OrderPayload> ORDERS = TopicRef.of("repro-orders", OrderPayload.class);
    static final TopicRef<byte[]> BINARY = TopicRef.of("repro-binary", byte[].class);
    static final TopicRef<String> BATCH_ITEM = TopicRef.of("repro-batch-item", String.class);
    static final TopicRef<String> BATCH_DONE = TopicRef.of("repro-batch-done", String.class);

    static final SignalRef<PaymentSignal> PAYMENT_CONFIRMED =
        SignalRef.of(ORDERS, "payment-confirmed", PaymentSignal.class);
    static final SignalRef<Void> FRAUD_REVIEW = SignalRef.keyOnly(ORDERS, "fraud-review");

    private static final PayloadCodecs JSON_CODECS = new JacksonPayloadCodecs(JsonMapper.builder().build());

    private final AtomicReference<TaskHandler<OrderPayload>> orderBody = new AtomicReference<>();
    private final AtomicReference<TaskHandler<byte[]>> binaryBody = new AtomicReference<>();
    private final AtomicReference<TaskHandler<String>> batchDoneBody = new AtomicReference<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .codecs(JSON_CODECS)
        .handler(new TopicHandler<OrderPayload>() {
            @Override
            public TopicRef<OrderPayload> topic() {
                return ORDERS;
            }

            @Override
            public void configure(TopicOptions.Builder options) {
                options.replaceable(true)
                    .concurrency(1)
                    .batchSize(1)
                    .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1))
                        .attempts(2)
                        .withJitter(0.0));
            }

            @Override
            public Decision handle(Task<OrderPayload> task) throws Exception {
                return orderBody.get().handle(task);
            }
        })
        .handler(new TopicHandler<byte[]>() {
            @Override
            public TopicRef<byte[]> topic() {
                return BINARY;
            }

            @Override
            public void configure(TopicOptions.Builder options) {
                options.retryPolicy(RetryPolicy.none());
            }

            @Override
            public Decision handle(Task<byte[]> task) throws Exception {
                return binaryBody.get().handle(task);
            }
        })
        .handler(TopicHandler.of(BATCH_ITEM, _ -> Decision.success()))
        .handler(new TopicHandler<String>() {
            @Override
            public TopicRef<String> topic() {
                return BATCH_DONE;
            }

            @Override
            public void configure(TopicOptions.Builder options) {
                options.retryPolicy(RetryPolicy.none());
            }

            @Override
            public Decision handle(Task<String> task) throws Exception {
                return batchDoneBody.get().handle(task);
            }
        }));

    @Test
    void exportsDeadLetterAndReplaysDeterministicallyWithoutDatabase(@TempDir Path tempDir) throws Exception {
        AtomicInteger prodChargeCalls = new AtomicInteger();
        AtomicInteger prodAuditCalls = new AtomicInteger();
        AtomicReference<String> prodIdempotencyKey = new AtomicReference<>();

        // Production handler: runs once("charge"), once("audit"), saves cursor, waits for PAYMENT_CONFIRMED,
        // waits for FRAUD_REVIEW (which times out), then crashes with a bug on step 2 and dead-letters.
        orderBody.set(task -> {
            prodIdempotencyKey.set(task.idempotencyKey());
            ChargeReceipt receipt = task.once("charge", ChargeReceipt.class, () -> {
                prodChargeCalls.incrementAndGet();
                return new ChargeReceipt("ch_" + task.requirePayload().orderId(), task.requirePayload().amountCents());
            });
            task.once("audit", () -> prodAuditCalls.incrementAndGet());
            if (task.cursor() == null) {
                task.saveCursor("charged:" + receipt.chargeId());
            }
            if (task.signal(PAYMENT_CONFIRMED) instanceof Signal.NotYet<?>) {
                return Decision.waitFor(PAYMENT_CONFIRMED, Duration.ofHours(1));
            }
            if (task.signal(FRAUD_REVIEW) instanceof Signal.NotYet<?>) {
                return Decision.waitFor(FRAUD_REVIEW, Duration.ofMinutes(10));
            }
            // Bug on step 2 that dead-letters in production
            throw new IllegalStateException("shipping label formatter NPE for " + receipt.chargeId());
        });

        long deadTaskId = ext.varde().push(TaskDraft.builder(ORDERS, "ord-42")
            .payload(new OrderPayload("ord-42", 4999))
            .header("x-tenant", "acme")
            .header("Authorization", "Bearer prod-secret")
            .build()).taskId();

        // Step 1: task runs once("charge"), once("audit"), saves cursor, waits for PAYMENT_CONFIRMED
        ext.tester().drain(ORDERS);
        assertThat(prodChargeCalls.get()).isEqualTo(1);
        assertThat(prodAuditCalls.get()).isEqualTo(1);

        // Deliver PAYMENT_CONFIRMED signal
        ext.varde().signal(PAYMENT_CONFIRMED, "ord-42", new PaymentSignal("gw-9876"));
        ext.tester().drain(ORDERS);

        // Advance clock past FRAUD_REVIEW timeout so FRAUD_REVIEW becomes TimedOut, then drain to dead-letter
        ext.tester().advanceClock(Duration.ofMinutes(15));
        ext.tester().drain(ORDERS);

        assertThat(ext).task(ORDERS, "ord-42").deadLettered();
        assertThat(prodChargeCalls.get()).isEqualTo(1);
        assertThat(prodAuditCalls.get()).isEqualTo(1);

        // Export the dead letter to JSON and write to disk (simulating a committed regression fixture)
        TaskExport exported = ext.varde().admin().exportTask(deadTaskId).orElseThrow();
        Path bundleFile = tempDir.resolve("order-42-repro.json");
        exported.writeTo(bundleFile);
        String json = exported.toJson();

        assertThat(exported.schemaVersion()).isEqualTo(TaskExport.SCHEMA_VERSION);
        assertThat(exported.state()).isEqualTo("dead_letter");
        assertThat(exported.priority()).as("an outcome has none").isNull();
        assertThat(exported.topic()).isEqualTo(ORDERS.name());
        assertThat(exported.identifier()).isEqualTo("ord-42");
        assertThat(exported.idempotencyKey()).isEqualTo(prodIdempotencyKey.get());
        assertThat(exported.cursor()).isEqualTo("charged:ch_ord-42");
        assertThat(exported.once()).containsOnlyKeys("charge", "audit");
        assertThat(exported.once().get("audit").isNull()).isTrue();
        assertThat(exported.signals()).containsOnlyKeys("payment-confirmed", "fraud-review");
        assertThat(exported.signals().get("payment-confirmed").status()).isEqualTo(TaskExport.SignalStatus.RECEIVED);
        assertThat(exported.signals().get("fraud-review").status()).isEqualTo(TaskExport.SignalStatus.TIMED_OUT);
        assertThat(exported.claims()).isGreaterThanOrEqualTo(2);
        assertThat(exported.failures()).isEqualTo(2);
        assertThat(exported.lastError()).contains("shipping label formatter NPE");
        assertThat(exported.attempts()).isNotEmpty();
        assertThat(exported.attempts().getFirst().trace()).isNotBlank();

        // --- DB-free JUnit regression test using TestTask.fromExport(...) ---
        AtomicBoolean chargeReinvoked = new AtomicBoolean(false);
        AtomicBoolean auditReinvoked = new AtomicBoolean(false);
        List<String> observed = new CopyOnWriteArrayList<>();

        TaskHandler<OrderPayload> fixedHandler = task -> {
            ChargeReceipt receipt = task.once("charge", ChargeReceipt.class, () -> {
                chargeReinvoked.set(true);
                throw new AssertionError("charge must NOT re-execute on replay!");
            });
            task.once("audit", () -> {
                auditReinvoked.set(true);
                throw new AssertionError("audit must NOT re-execute on replay!");
            });
            observed.add("receipt=" + receipt.chargeId() + ":" + receipt.amountCents());
            observed.add("cursor=" + task.cursor());
            observed.add("idempotency=" + task.idempotencyKey());
            observed.add("tenant=" + task.headers().get("x-tenant"));
            observed.add("failures=" + task.failures());
            if (task.signal(PAYMENT_CONFIRMED) instanceof Signal.Received<PaymentSignal>(var sig)) {
                observed.add("payment=" + sig.gatewayRef());
            }
            if (task.signal(FRAUD_REVIEW) instanceof Signal.TimedOut<?>) {
                observed.add("fraud=timed_out");
            }
            return Decision.success();
        };

        // Load from JSON string
        TestTask<OrderPayload> reproFromJson = TestTask.fromExport(json, JSON_CODECS, ORDERS);
        Decision decision = reproFromJson.run(fixedHandler);

        assertThat(decision).isSuccess();
        assertThat(chargeReinvoked).isFalse();
        assertThat(auditReinvoked).isFalse();
        assertThat(observed).containsExactly(
            "receipt=ch_ord-42:4999",
            "cursor=charged:ch_ord-42",
            "idempotency=" + prodIdempotencyKey.get(),
            "tenant=acme",
            "failures=2",
            "payment=gw-9876",
            "fraud=timed_out"
        );

        // Also verify loading from file on disk works identically
        TestTask<OrderPayload> reproFromFile = TestTask.fromExport(bundleFile, JSON_CODECS, ORDERS);
        assertThat(reproFromFile.run(fixedHandler)).isSuccess();
        assertThat(chargeReinvoked).isFalse();
        assertThat(auditReinvoked).isFalse();

        // Verify fluent overrides: clearing a once step forces re-execution, overriding signal changes state
        AtomicInteger forcedCalls = new AtomicInteger();
        TestTask<OrderPayload> tweaked = TestTask.fromExport(json, JSON_CODECS, ORDERS)
            .withoutOnce("charge")
            .withoutHeader("Authorization")
            .withSignal(FRAUD_REVIEW, null);

        Decision tweakedDecision = tweaked.run(task -> {
            ChargeReceipt r = task.once("charge", ChargeReceipt.class, () -> {
                forcedCalls.incrementAndGet();
                return new ChargeReceipt("ch_override", 1);
            });
            assertThat(r.chargeId()).isEqualTo("ch_override");
            assertThat(task.headers()).doesNotContainKey("Authorization");
            assertThat(task.signal(FRAUD_REVIEW)).isInstanceOf(Signal.Received.class);
            return Decision.success();
        });
        assertThat(tweakedDecision).isSuccess();
        assertThat(forcedCalls.get()).isEqualTo(1);
    }

    @Test
    void redactsSensitiveHeadersPayloadAndTracesOnExport() throws Exception {
        orderBody.set(_ -> Decision.deadLetter(new IllegalStateException("bad card")));
        long id = ext.varde().push(TaskDraft.builder(ORDERS, "ord-pii")
            .payload(new OrderPayload("a private order", 9900))
            .header("Authorization", "Bearer super-secret")
            .header("X-Api-Key", "sk_live_12345")
            .header("x-tenant", "acme")
            .build()).taskId();
        ext.tester().drain(ORDERS);

        TaskExport redacted = ext.varde().admin().exportTask(id, ExportOptions.builder()
            .redactHeaders("authorization", "x-api-key")
            .omitPayload()
            .omitErrorTraces()
            .build()).orElseThrow();

        String json = redacted.toJson();
        assertThat(json)
            .doesNotContain("super-secret", "sk_live_12345", "a private order", "amountCents")
            .contains("\"Authorization\": \"[REDACTED]\"", "\"X-Api-Key\": \"[REDACTED]\"", "\"x-tenant\": \"acme\"")
            .contains("\"payloadOmitted\": true", "\"tracesOmitted\": true");

        // Developer can hydrate redacted bundle and supply a synthetic test payload
        TestTask<OrderPayload> repro = TestTask.fromExport(json, JSON_CODECS, ORDERS)
            .withPayload(new OrderPayload("synthetic", 100));
        assertThat(repro.payload()).isEqualTo(new OrderPayload("synthetic", 100));
        assertThat(repro.headers()).containsEntry("Authorization", "[REDACTED]");
    }

    @Test
    void exportsAndRestoresBinaryPayloadsAsBase64() throws Exception {
        byte[] rawBytes = new byte[] {0x00, 0x01, 0x02, (byte) 0x80, (byte) 0xFE, (byte) 0xFF, 0x7F};
        binaryBody.set(_ -> Decision.deadLetter(new IllegalStateException("corrupt frame")));

        long id = ext.varde().push(BINARY, "bin-1", rawBytes).taskId();
        ext.tester().drain(BINARY);

        TaskExport exported = ext.varde().admin().exportTask(id).orElseThrow();
        assertThat(exported.contentType()).isEqualTo("bin");
        assertThat(exported.payload()).isNotNull();
        assertThat(exported.payload().encoding()).isEqualTo(TaskExport.Encoding.BASE64);

        TestTask<byte[]> repro = TestTask.fromExport(exported.toJson(), BINARY);
        assertThat(repro.payload()).isEqualTo(rawBytes);
    }

    @Test
    void exportsQueuedAndSuspendedTasksAndReturnsEmptyForUnknownId() {
        long queuedId = ext.varde().push(TaskDraft.builder(ORDERS, "ord-queued")
            .payload(new OrderPayload("ord-queued", 500))
            .header("x-env", "prod")
            .priority(3)
            .suspended("waiting on manual review")
            .build()).taskId();

        TaskExport queued = ext.varde().admin().exportTask(queuedId).orElseThrow();
        assertThat(queued.state()).isEqualTo("suspended");
        assertThat(queued.lastError()).isEqualTo("waiting on manual review");
        assertThat(queued.headers()).containsEntry("x-env", "prod");
        assertThat(queued.completedAt()).isNull();
        assertThat(queued.priority()).isEqualTo(3);

        assertThat(ext.varde().admin().exportTask(999_999_999L)).isEmpty();
    }

    @Test
    void seedsExportedBundleIntoEmbeddedPostgresAndVerifiesCrashSafety() {
        AtomicInteger prodChargeCalls = new AtomicInteger();
        AtomicReference<String> originalIdempotencyKey = new AtomicReference<>();

        orderBody.set(task -> {
            originalIdempotencyKey.set(task.idempotencyKey());
            task.once("charge", ChargeReceipt.class, () -> {
                prodChargeCalls.incrementAndGet();
                return new ChargeReceipt("ch_seed", 2500);
            });
            task.saveCursor("after-charge");
            if (task.signal(PAYMENT_CONFIRMED) instanceof Signal.NotYet<?>) {
                return Decision.waitFor(PAYMENT_CONFIRMED, Duration.ofHours(1));
            }
            return Decision.deadLetter(new IllegalStateException("bug in step 2"));
        });

        long id = ext.varde().push(ORDERS, "ord-seed", new OrderPayload("ord-seed", 2500)).taskId();
        ext.tester().drain(ORDERS);
        ext.varde().signal(PAYMENT_CONFIRMED, "ord-seed", new PaymentSignal("gw-seed"));
        ext.tester().drain(ORDERS);
        assertThat(ext).task(ORDERS, "ord-seed").deadLettered();
        assertThat(prodChargeCalls.get()).isEqualTo(1);

        String bundleJson = ext.varde().admin().exportTask(id).orElseThrow().toJson();

        // Wipe the database completely, install fixed handler, and seed the exported bundle!
        ext.tester().reset();

        AtomicInteger replayChargeCalls = new AtomicInteger();
        AtomicInteger step2Calls = new AtomicInteger();
        orderBody.set(task -> {
            ChargeReceipt receipt = task.once("charge", ChargeReceipt.class, () -> {
                replayChargeCalls.incrementAndGet();
                return new ChargeReceipt("should-never-run", 0);
            });
            assertThat(receipt).isEqualTo(new ChargeReceipt("ch_seed", 2500));
            assertThat(task.cursor()).isEqualTo("after-charge");
            assertThat(task.idempotencyKey()).isEqualTo(originalIdempotencyKey.get());
            assertThat(task.signal(PAYMENT_CONFIRMED)).isEqualTo(new Signal.Received<>(new PaymentSignal("gw-seed")));
            task.once("ship", String.class, () -> "label-" + step2Calls.incrementAndGet());
            return Decision.success();
        });

        // Verify direct seedExport + drain
        long seededId = ext.tester().seedExport(bundleJson);
        ext.tester().drain(ORDERS);
        assertThat(ext.varde().admin().find(seededId)).get()
            .extracting(TaskSummary::state)
            .isEqualTo("succeeded");
        assertThat(replayChargeCalls.get()).isZero();

        // Also verify crash safety via CrashTest on the exported bundle!
        TaskExport bundle = TaskExport.fromJson(bundleJson);
        ext.tester().crashTest().assertScenario(
            run -> {
                ext.tester().seedExport(bundle.withIdentifier("ord-crash-" + run));
                ext.tester().drain(ORDERS);
            },
            run -> assertThat(ext).task(ORDERS, "ord-crash-" + run).succeeded()
        );
        assertThat(replayChargeCalls.get()).isZero();
    }

    @Test
    void preservesBatchSummaryAndTopicMismatchGuard() throws Exception {
        batchDoneBody.set(_ -> Decision.deadLetter(new IllegalStateException("summary failed")));

        long batchId = ext.varde().batches().create("nightly")
            .onComplete(BATCH_DONE, "batch-done-1", "done")
            .open();
        ext.varde().push(TaskDraft.builder(BATCH_ITEM, "item-1").payload("a").batch(batchId).build());
        ext.varde().batches().seal(batchId);
        ext.tester().drain(BATCH_ITEM);
        ext.tester().drain(BATCH_DONE);

        long doneId = ext.tester().task(BATCH_DONE, "batch-done-1").taskId();
        TaskExport exported = ext.varde().admin().exportTask(doneId).orElseThrow();
        assertThat(exported.batchSummary()).isEqualTo(new BatchSummary(batchId, "nightly", 1, 1, 0, 0, 0, 0));

        TestTask<String> repro = TestTask.fromExport(exported.toJson(), BATCH_DONE);
        assertThat(repro.batchSummary()).isEqualTo(new BatchSummary(batchId, "nightly", 1, 1, 0, 0, 0, 0));

        assertThatThrownBy(() -> TestTask.fromExport(exported, JSON_CODECS, ORDERS))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("repro-batch-done");
    }
}
