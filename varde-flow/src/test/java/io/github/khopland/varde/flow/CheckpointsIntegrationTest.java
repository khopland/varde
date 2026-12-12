package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CheckpointsIntegrationTest {

    record Invoice(String id, String email) {}

    record Line(String sku, int quantity) {}

    record Receipt(String invoiceId, long totalCents) {}

    enum Stage { RENDERED, SENT }

    interface Renderer {
        byte[] render(String invoiceId);
    }

    interface Catalog {
        List<Line> lines(String invoiceId);

        Map<String, Line> bySku(String invoiceId);

        Optional<Line> discount(String invoiceId);
    }

    interface Storage {
        String put(String key, byte[] bytes);
    }

    interface Mailer {
        void send(String email, String url);
    }

    /** A generic repository whose return type variable is bound by a sub-interface. */
    interface Repo<E> {
        E load(String id);
    }

    interface ReceiptRepo extends Repo<Receipt> {}

    static final TopicRef<Invoice> INVOICES = TopicRef.of("invoices", Invoice.class);
    static final TopicRef<Invoice> SINGULAR_INVOICES = TopicRef.of("singular-invoices", Invoice.class);

    private static final TopicOptions OPTIONS = TopicOptions.builder()
        .concurrency(1)
        .batchSize(1)
        .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1)).attempts(10))
        .build();

    private final AtomicReference<CheckpointedHandler<Invoice>> body =
        new AtomicReference<>((task, cp) -> Decision.success());

    private final VardeFlows flows = VardeFlows.builder()
        .typeAlias("com.acme.legacy.OldReceipt", Receipt.class)
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .configure(flows)
            .topic(INVOICES, OPTIONS, flows.checkpointed((task, cp) -> body.get().handle(task, cp)))
            .topic(SINGULAR_INVOICES, OPTIONS.toBuilder().ordering(Ordering.SINGULAR).build(),
                flows.checkpointed((task, cp) -> body.get().handle(task, cp))));

    // ---------------------------------------------------------------------------------------------
    // cp.use(...) proxies
    // ---------------------------------------------------------------------------------------------

    @Test
    void proxiedServicesResumeAfterFailureWithGenericReturnTypesAndIdempotencyKeys() throws Exception {
        AtomicInteger renders = new AtomicInteger();
        AtomicInteger lineCalls = new AtomicInteger();
        AtomicInteger puts = new AtomicInteger();
        AtomicInteger sends = new AtomicInteger();
        List<String> putKeys = new CopyOnWriteArrayList<>();
        List<Object> replayedLines = new CopyOnWriteArrayList<>();
        List<Object> replayedMaps = new CopyOnWriteArrayList<>();
        List<Optional<Line>> replayedOptionals = new CopyOnWriteArrayList<>();

        Renderer renderer = id -> {
            renders.incrementAndGet();
            return ("pdf:" + id).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        };
        Catalog catalog = new Catalog() {
            @Override
            public List<Line> lines(String invoiceId) {
                lineCalls.incrementAndGet();
                return List.of(new Line("a", 1), new Line("b", 2));
            }

            @Override
            public Map<String, Line> bySku(String invoiceId) {
                return Map.of("a", new Line("a", 1));
            }

            @Override
            public Optional<Line> discount(String invoiceId) {
                return Optional.of(new Line("promo", 1));
            }
        };
        Storage storage = (key, bytes) -> {
            puts.incrementAndGet();
            putKeys.add(Flow.currentIdempotencyKey().orElseThrow());
            return "s3://bucket/" + key;
        };
        Mailer mailer = (email, url) -> {
            if (sends.incrementAndGet() == 1) {
                throw new IllegalStateException("SMTP down");
            }
        };

        body.set((task, cp) -> {
            assertThat(Flow.currentIdempotencyKey()).isEmpty();
            Invoice invoice = task.payload();
            byte[] pdf = cp.use(renderer).render(invoice.id());
            List<Line> lines = cp.use(catalog).lines(invoice.id());
            Map<String, Line> bySku = cp.use(catalog).bySku(invoice.id());
            Optional<Line> discount = cp.use(catalog).discount(invoice.id());
            replayedLines.add(lines.getFirst());
            replayedMaps.add(bySku.get("a"));
            replayedOptionals.add(discount);
            String url = cp.use(storage).put(invoice.id(), pdf);
            cp.use(mailer).send(invoice.email(), url);
            return Decision.success();
        });

        long taskId = push(INVOICES, new Invoice("inv-1", "a@example.com"));

        assertThat(ext.tester().step(INVOICES)).isEqualTo(1);
        assertThat(ext.tester().task(INVOICES, "inv-1").state()).isEqualTo("scheduled");
        assertThat(checkpointNames(taskId)).containsExactly(
            "Renderer.render", "Catalog.lines", "Catalog.bySku", "Catalog.discount", "Storage.put");

        retryNow(INVOICES);

        ext.tester().assertSucceeded(INVOICES, "inv-1");
        assertThat(renders).hasValue(1);
        assertThat(lineCalls).hasValue(1);
        assertThat(puts).hasValue(1);
        assertThat(sends).hasValue(2);
        assertThat(putKeys).containsExactly("invoices:" + taskId + ":5");
        // The replayed values keep their element types (records, not JSON maps)
        assertThat(replayedLines).containsExactly(new Line("a", 1), new Line("a", 1));
        assertThat(replayedMaps).containsExactly(new Line("a", 1), new Line("a", 1));
        assertThat(replayedOptionals).containsOnly(Optional.of(new Line("promo", 1)));
        // Cleaned up in the success transaction
        assertThat(checkpointNames(taskId)).isEmpty();
    }

    @Test
    void proxyResolvesTypeVariablesBoundBySubInterfacesAndPassesObjectMethodsThrough() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        ReceiptRepo repo = id -> {
            loads.incrementAndGet();
            return new Receipt(id, 1200);
        };
        List<Receipt> seen = new CopyOnWriteArrayList<>();
        AtomicInteger attempts = new AtomicInteger();
        body.set((task, cp) -> {
            ReceiptRepo proxied = cp.use(repo);
            assertThat(proxied.toString()).startsWith("Checkpointed[");
            assertThat(proxied).isEqualTo(proxied).isNotEqualTo(repo);
            assertThat(cp.use(repo)).isSameAs(proxied);
            seen.add(proxied.load(task.payload().id()));
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("crash after load");
            }
            return Decision.success();
        });

        long taskId = push(INVOICES, new Invoice("inv-repo", "r@example.com"));
        ext.tester().step(INVOICES);
        assertThat(valueTypes(taskId)).containsExactly(Receipt.class.getName());
        retryNow(INVOICES);

        ext.tester().assertSucceeded(INVOICES, "inv-repo");
        assertThat(loads).hasValue(1);
        assertThat(seen).containsExactly(new Receipt("inv-repo", 1200), new Receipt("inv-repo", 1200));
    }

    @Test
    void useRejectsObjectsWithoutInterfaces() throws Exception {
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        body.set((task, cp) -> {
            try {
                cp.use(new Object());
            } catch (IllegalArgumentException e) {
                errors.add(e);
            }
            return Decision.success();
        });
        push(INVOICES, new Invoice("inv-noiface", "o@example.com"));
        ext.tester().step(INVOICES);
        assertThat(errors).singleElement().satisfies(e -> assertThat(e).hasMessageContaining("implements none"));
    }

    // ---------------------------------------------------------------------------------------------
    // step / run / call / callVoid
    // ---------------------------------------------------------------------------------------------

    @Test
    void lambdaStepsReplayResultsOfEveryShapeAcrossRetries() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        List<List<Object>> observed = new CopyOnWriteArrayList<>();
        List<String> keys = new CopyOnWriteArrayList<>();
        AtomicInteger attempts = new AtomicInteger();

        body.set((task, cp) -> {
            List<Object> results = new ArrayList<>();
            results.add(cp.step("receipt", () -> {
                executions.incrementAndGet();
                return new Receipt(task.payload().id(), 4200);
            }));
            results.add(cp.step("count", () -> {
                executions.incrementAndGet();
                return 42;
            }));
            results.add(cp.step("stage", () -> {
                executions.incrementAndGet();
                return Stage.RENDERED;
            }));
            results.add(String.valueOf(cp.step("nothing", () -> {
                executions.incrementAndGet();
                return (String) null;
            })));
            results.add(cp.step("no-lines", () -> {
                executions.incrementAndGet();
                return List.<Line>of();
            }));
            results.add(cp.step("lines", new TypeRef<List<Line>>() {}, () -> {
                executions.incrementAndGet();
                return List.of(new Line("x", 3));
            }));
            cp.run("audit", () -> executions.incrementAndGet());
            results.add(cp.call("charge", key -> {
                executions.incrementAndGet();
                keys.add(key);
                assertThat(Flow.currentIdempotencyKey()).contains(key);
                return "ch_" + key;
            }));
            results.add(cp.call("labels", new TypeRef<List<String>>() {}, key -> {
                executions.incrementAndGet();
                return List.of("label-" + key);
            }));
            cp.callVoid("notify", key -> {
                executions.incrementAndGet();
                keys.add(key);
            });
            results.add(cp.step(() -> {
                executions.incrementAndGet();
                return "unnamed";
            }));
            observed.add(results);
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("crash at the end");
            }
            return Decision.success();
        });

        long taskId = push(INVOICES, new Invoice("inv-2", "b@example.com"));
        ext.tester().step(INVOICES);
        assertThat(executions).hasValue(11);
        assertThat(checkpointNames(taskId)).containsExactly(
            "receipt", "count", "stage", "nothing", "no-lines", "lines", "audit", "charge", "labels", "notify", "step");

        retryNow(INVOICES);
        ext.tester().assertSucceeded(INVOICES, "inv-2");

        assertThat(executions).as("no step ran twice").hasValue(11);
        assertThat(observed).hasSize(2);
        assertThat(observed.get(1)).isEqualTo(observed.get(0));
        assertThat(observed.get(1).get(4)).isEqualTo(List.of());
        assertThat(observed.get(1).get(5)).isEqualTo(List.of(new Line("x", 3)));
        assertThat(keys).containsExactly("invoices:" + taskId + ":8", "invoices:" + taskId + ":10");
        assertThat(checkpointNames(taskId)).isEmpty();
    }

    @Test
    void stepsResumeFromTheFirstIncompleteStepAfterEachCrash() throws Exception {
        AtomicInteger step1 = new AtomicInteger();
        AtomicInteger step2 = new AtomicInteger();
        AtomicInteger step3 = new AtomicInteger();
        body.set((task, cp) -> {
            cp.run("one", step1::incrementAndGet);
            cp.run("two", () -> {
                if (step2.incrementAndGet() < 3) {
                    throw new IllegalStateException("flaky two");
                }
            });
            cp.run("three", step3::incrementAndGet);
            return Decision.success();
        });

        long taskId = push(SINGULAR_INVOICES, new Invoice("inv-3", "c@example.com"));
        ext.tester().step(SINGULAR_INVOICES);
        retryNow(SINGULAR_INVOICES);
        assertThat(checkpointNames(taskId)).containsExactly("one");
        retryNow(SINGULAR_INVOICES);

        ext.tester().assertSucceeded(SINGULAR_INVOICES, "inv-3");
        assertThat(step1).hasValue(1);
        assertThat(step2).hasValue(3);
        assertThat(step3).hasValue(1);
        assertThat(checkpointNames(taskId)).isEmpty();
    }

    @Test
    void laterAndRetryKeepCheckpointsWhileNonSuccessOutcomesLeaveThemForPruning() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        AtomicInteger attempts = new AtomicInteger();
        body.set((task, cp) -> {
            cp.run("once", runs::incrementAndGet);
            return attempts.incrementAndGet() == 1 ? Decision.later(Duration.ofSeconds(5)) : Decision.filtered("done");
        });

        long taskId = push(INVOICES, new Invoice("inv-later", "l@example.com"));
        ext.tester().step(INVOICES);
        assertThat(checkpointNames(taskId)).containsExactly("once");
        retryNow(INVOICES);
        ext.tester().assertFiltered(INVOICES, "inv-later");
        assertThat(runs).hasValue(1);
        // Filtered is not a success: the rows stay until they are pruned as orphans.
        assertThat(checkpointNames(taskId)).containsExactly("once");
        assertThat(flows.pruneOrphanedCheckpoints()).isZero(); // younger than the retention
        ext.advanceClock(Duration.ofDays(8));
        assertThat(flows.pruneOrphanedCheckpoints()).isEqualTo(1);
        assertThat(checkpointNames(taskId)).isEmpty();
    }

    // ---------------------------------------------------------------------------------------------
    // Dead letters, drift and code errors
    // ---------------------------------------------------------------------------------------------

    @Test
    void deadLetteredTasksKeepCheckpointsAndResumeWhenRevived() throws Exception {
        AtomicInteger charges = new AtomicInteger();
        AtomicInteger attempts = new AtomicInteger();
        body.set((task, cp) -> {
            String charge = cp.call("charge", key -> "ch-" + charges.incrementAndGet());
            if (attempts.incrementAndGet() == 1) {
                return Decision.deadLetter(new IllegalStateException("bad address for " + charge));
            }
            cp.run("ship", () -> {});
            return Decision.success();
        });

        long taskId = push(INVOICES, new Invoice("inv-dl", "d@example.com"));
        ext.tester().step(INVOICES);
        ext.tester().assertDeadLettered(INVOICES, "inv-dl");
        assertThat(checkpointNames(taskId)).containsExactly("charge");

        // Pruning never touches a dead letter's checkpoints, however old
        execute("UPDATE varde.flow_checkpoint SET created_at = now() - interval '30 days' WHERE task_id = " + taskId);
        assertThat(flows.pruneOrphanedCheckpoints()).isZero();

        assertThat(ext.varde().admin().reviveDeadLetters(taskId)).isEqualTo(1);
        ext.tester().step(INVOICES);

        VardeAdmin.TaskSummary revived = ext.tester().assertSucceeded(INVOICES, "inv-dl");
        assertThat(revived.taskId()).isNotEqualTo(taskId);
        assertThat(charges).hasValue(1);
        assertThat(checkpointNames(taskId)).isEmpty();
        assertThat(checkpointNames(revived.taskId())).isEmpty();
        assertThat(count("SELECT count(*) FROM varde.flow_checkpoint")).isZero();
    }

    @Test
    void idempotencyKeysSurviveRevivesSoARetriedSideEffectReusesItsKey() throws Exception {
        List<String> chargeKeys = new CopyOnWriteArrayList<>();
        List<String> payoutKeys = new CopyOnWriteArrayList<>();
        AtomicInteger payouts = new AtomicInteger();
        body.set((task, cp) -> {
            cp.callVoid("charge", chargeKeys::add);
            try {
                cp.callVoid("payout", key -> {
                    payoutKeys.add(key);
                    if (payouts.incrementAndGet() < 3) {
                        // The provider applied the payout but the response timed out
                        throw new IllegalStateException("timeout");
                    }
                });
            } catch (IllegalStateException e) {
                return Decision.deadLetter(e);
            }
            return Decision.success();
        });

        long first = push(INVOICES, new Invoice("inv-keys", "k@example.com"));
        ext.tester().step(INVOICES);
        ext.varde().admin().reviveDeadLetters(first);
        ext.tester().step(INVOICES);
        long second = ext.tester().task(INVOICES, "inv-keys").taskId();
        ext.varde().admin().reviveDeadLetters(second);
        ext.tester().step(INVOICES);

        ext.tester().assertSucceeded(INVOICES, "inv-keys");
        assertThat(chargeKeys).containsExactly("invoices:" + first + ":1");
        assertThat(payoutKeys).containsOnly("invoices:" + first + ":2").hasSize(3);
    }

    @Test
    void revivingWithAnEditedPayloadAlsoResumesAfterCompletedSteps() throws Exception {
        AtomicInteger charges = new AtomicInteger();
        List<String> emails = new CopyOnWriteArrayList<>();
        body.set((task, cp) -> {
            cp.call("charge", key -> "ch-" + charges.incrementAndGet());
            String email = task.payload().email();
            if (!email.contains("@")) {
                return Decision.deadLetter(new IllegalArgumentException("bad email"));
            }
            cp.run("mail", () -> emails.add(email));
            return Decision.success();
        });

        long taskId = push(INVOICES, new Invoice("inv-edit", "broken"));
        ext.tester().step(INVOICES);
        ext.tester().assertDeadLettered(INVOICES, "inv-edit");

        Optional<Long> newId = ext.varde().admin().reviveWithPayload(INVOICES, taskId, new Invoice("inv-edit", "fixed@example.com"));
        assertThat(newId).isPresent();
        ext.tester().step(INVOICES);

        ext.tester().assertSucceeded(INVOICES, "inv-edit");
        assertThat(charges).hasValue(1);
        assertThat(emails).containsExactly("fixed@example.com");
        assertThat(count("SELECT count(*) FROM varde.flow_checkpoint")).isZero();
    }

    @Test
    void renamedOrReorderedStepsDeadLetterTheTaskAndKeepItsCheckpoints() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        body.set((task, cp) -> {
            boolean first = attempts.incrementAndGet() == 1;
            cp.run(first ? "reserve" : "charge", () -> {});
            if (first) {
                throw new IllegalStateException("crash");
            }
            return Decision.success();
        });

        long taskId = push(INVOICES, new Invoice("inv-drift", "e@example.com"));
        ext.tester().step(INVOICES);
        retryNow(INVOICES);

        VardeAdmin.TaskSummary dead = ext.tester().assertDeadLettered(INVOICES, "inv-drift");
        assertThat(dead.lastError()).contains("CheckpointException").contains("'reserve'").contains("'charge'");
        assertThat(checkpointNames(taskId)).containsExactly("reserve");
    }

    @Test
    void handlersThatSwallowCheckpointErrorsAreStillDeadLettered() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        body.set((task, cp) -> {
            if (attempts.incrementAndGet() == 1) {
                cp.step("a", () -> "x");
                throw new IllegalStateException("crash");
            }
            try {
                cp.step("b", () -> "y");
            } catch (CheckpointException ignored) {
                // swallowed by user code
            }
            return Decision.success();
        });
        push(INVOICES, new Invoice("inv-swallow", "s@example.com"));
        ext.tester().step(INVOICES);
        retryNow(INVOICES);
        ext.tester().assertDeadLettered(INVOICES, "inv-swallow", e -> e.contains("CheckpointException"));
    }

    @Test
    void nonEmptyRawContainersFailFastButEmptyOnesAreStoredCleanly() throws Exception {
        AtomicInteger rawCalls = new AtomicInteger();
        body.set((task, cp) -> {
            List<String> empty = cp.step("empty", () -> new ArrayList<String>());
            assertThat(empty).isEmpty();
            Map<String, String> emptyMap = cp.step("empty-map", Map::of);
            assertThat(emptyMap).isEmpty();
            Optional<String> none = cp.step("none", Optional::<String>empty);
            assertThat(none).isEmpty();
            cp.step("raw", () -> {
                rawCalls.incrementAndGet();
                return List.of("a", "b");
            });
            return Decision.success();
        });

        long taskId = push(INVOICES, new Invoice("inv-raw", "f@example.com"));
        ext.tester().step(INVOICES);

        VardeAdmin.TaskSummary dead = ext.tester().assertDeadLettered(INVOICES, "inv-raw");
        assertThat(dead.lastError()).contains("without element type information").contains("TypeRef");
        assertThat(rawCalls).hasValue(1);
        assertThat(checkpointNames(taskId)).containsExactly("empty", "empty-map", "none");
    }

    @Test
    void nestedStepsAreRejected() throws Exception {
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        body.set((task, cp) -> {
            cp.run("outer", () -> {
                try {
                    cp.run("inner", () -> {});
                } catch (IllegalStateException e) {
                    errors.add(e);
                }
            });
            return Decision.success();
        });
        push(INVOICES, new Invoice("inv-nested", "n@example.com"));
        ext.tester().step(INVOICES);
        ext.tester().assertSucceeded(INVOICES, "inv-nested");
        assertThat(errors).singleElement().satisfies(e -> assertThat(e).hasMessageContaining("inside another step"));
    }

    // ---------------------------------------------------------------------------------------------
    // Types: aliases and concurrent writers
    // ---------------------------------------------------------------------------------------------

    @Test
    void typeAliasReplaysValuesStoredUnderARenamedClass() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        List<Receipt> seen = new CopyOnWriteArrayList<>();
        AtomicInteger attempts = new AtomicInteger();
        body.set((task, cp) -> {
            seen.add(cp.step("receipt", () -> {
                loads.incrementAndGet();
                return new Receipt("inv-alias", 7);
            }));
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("crash");
            }
            return Decision.success();
        });

        long taskId = push(INVOICES, new Invoice("inv-alias", "g@example.com"));
        ext.tester().step(INVOICES);
        // Simulate a deploy that renamed the class: the stored row names the old class
        execute("UPDATE varde.flow_checkpoint SET value_type = 'com.acme.legacy.OldReceipt' WHERE task_id = " + taskId);
        retryNow(INVOICES);

        ext.tester().assertSucceeded(INVOICES, "inv-alias");
        assertThat(loads).hasValue(1);
        assertThat(seen).containsExactly(new Receipt("inv-alias", 7), new Receipt("inv-alias", 7));
    }

    @Test
    void unknownStoredClassWithoutAliasDeadLettersWithAHint() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        body.set((task, cp) -> {
            cp.step("receipt", () -> new Receipt("x", 1));
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("crash");
            }
            return Decision.success();
        });
        long taskId = push(INVOICES, new Invoice("inv-gone", "h@example.com"));
        ext.tester().step(INVOICES);
        execute("UPDATE varde.flow_checkpoint SET value_type = 'com.acme.Deleted' WHERE task_id = " + taskId);
        retryNow(INVOICES);
        ext.tester().assertDeadLettered(INVOICES, "inv-gone", e -> e.contains("typeAlias"));
    }

    @Test
    void aStepSavedFirstByAnotherExecutionWinsAndIsReturned() throws Exception {
        List<String> results = new CopyOnWriteArrayList<>();
        body.set((task, cp) -> {
            results.add(cp.step("token", () -> {
                // A zombie execution of the same task (lost lease) saves this step first
                execute("INSERT INTO varde.flow_checkpoint"
                    + " (task_id, seq, origin_task_id, name, value_type, content_type, payload) VALUES (" + task.id()
                    + ", 1, " + task.id() + ", 'token', 'java.lang.String', 'json', convert_to('\"zombie\"', 'UTF8'))");
                return "mine";
            }));
            return Decision.success();
        });
        push(INVOICES, new Invoice("inv-zombie", "z@example.com"));
        ext.tester().step(INVOICES);
        ext.tester().assertSucceeded(INVOICES, "inv-zombie");
        assertThat(results).containsExactly("zombie");
    }

    // ---------------------------------------------------------------------------------------------
    // Pruning and pay-for-what-you-use
    // ---------------------------------------------------------------------------------------------

    @Test
    void pruneDeletesOnlyOldCheckpointsOfTasksThatAreGone() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        body.set((task, cp) -> {
            cp.run("one", () -> {});
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("keep me queued");
            }
            return Decision.success();
        });
        long queued = push(INVOICES, new Invoice("inv-queued", "q@example.com"));
        ext.tester().step(INVOICES);

        execute("INSERT INTO varde.flow_checkpoint (task_id, seq, origin_task_id, name, content_type, payload, created_at)"
            + " VALUES (999999, 1, 999999, 'old', 'void', ''::bytea, now() - interval '30 days'),"
            + "        (999999, 2, 999999, 'old', 'void', ''::bytea, now() - interval '30 days'),"
            + "        (888888, 1, 888888, 'young', 'void', ''::bytea, now() + interval '2 days')");
        ext.advanceClock(Duration.ofDays(8));

        assertThat(flows.pruneOrphanedCheckpoints()).isEqualTo(2);
        assertThat(checkpointNames(999999)).isEmpty();
        assertThat(checkpointNames(888888)).containsExactly("young");
        assertThat(checkpointNames(queued)).containsExactly("one");
    }

    @Test
    void checkpointedTasksRegisterNoTopicsThreadsOrListeners() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        body.set((task, cp) -> {
            runs.incrementAndGet();
            return Decision.success(); // never touches cp: no checkpoint SQL at all
        });
        push(INVOICES, new Invoice("inv-free", "p@example.com"));
        ext.tester().step(INVOICES);
        ext.tester().assertSucceeded(INVOICES, "inv-free");
        assertThat(runs).hasValue(1);

        assertThat(ext.varde().admin().topics()).extracting(VardeAdmin.TopicInfo::name)
            .containsExactlyInAnyOrder("invoices", "singular-invoices");
        assertThat(Thread.getAllStackTraces().keySet()).extracting(Thread::getName)
            .noneMatch(n -> n.toLowerCase(java.util.Locale.ROOT).contains("flow"));
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                 "SELECT count(*) FROM pg_stat_activity WHERE query ILIKE 'LISTEN%flow%'")) {
            rs.next();
            assertThat(rs.getInt(1)).isZero();
        }
        assertThat(count("SELECT count(*) FROM varde.flow_checkpoint")).isZero();
    }

    @Test
    void checkpointedHandlerFailsClearlyWhenFlowsIsNotConfigured() {
        VardeFlows unbound = VardeFlows.builder().build();
        assertThatThrownBy(() -> unbound.<Invoice>checkpointed((task, cp) -> Decision.success())
            .handle(io.github.khopland.varde.junit.TestTask.of(INVOICES, "x", new Invoice("x", "y"))))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("configure(flows)");
    }

    // ---------------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------------

    private long push(TopicRef<Invoice> topic, Invoice invoice) {
        PushResult result = ext.varde().push(TaskDraft.of(topic, invoice.id(), invoice));
        return result.taskId();
    }

    private void retryNow(TopicRef<?> topic) {
        ext.advanceClock(Duration.ofSeconds(10));
        assertThat(ext.tester().step(topic)).isEqualTo(1);
    }

    private List<String> checkpointNames(long taskId) throws Exception {
        return strings("SELECT name FROM varde.flow_checkpoint WHERE task_id = " + taskId + " ORDER BY seq");
    }

    private List<String> valueTypes(long taskId) throws Exception {
        return strings("SELECT value_type FROM varde.flow_checkpoint WHERE task_id = " + taskId + " ORDER BY seq");
    }

    private List<String> strings(String sql) throws Exception {
        List<String> out = new ArrayList<>();
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                out.add(rs.getString(1));
            }
        }
        return out;
    }

    private int count(String sql) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private void execute(String sql) throws Exception {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
