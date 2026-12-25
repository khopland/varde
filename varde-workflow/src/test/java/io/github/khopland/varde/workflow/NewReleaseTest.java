package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeTester;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** A run that began on one release of an application and goes on with the next. */
final class NewReleaseTest {

    record Go(String who) {}

    sealed interface Payment {}

    record Card(String number) implements Payment {}

    record Invoice(String address) implements Payment {}

    interface Pay extends WorkflowSpec<String, String> {}

    private static final Workflow.Key<Payment> PAYMENT = Workflow.Key.of("payment", Payment.class);
    private static final Workflow.Key<Card> CARD = Workflow.Key.of("payment", Card.class);
    private static final Workflow.Key<Invoice> INVOICE = Workflow.Key.of("payment", Invoice.class);

    private final EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
    private final AtomicInteger chosen = new AtomicInteger();

    @AfterEach
    void dropDatabase() {
        db.close();
    }

    /** Does {@code work} on a node with this code. */
    private void release(WorkflowHandler<?, ?> code, BiConsumer<VardeWorkflows, WorkflowTester> work) {
        VardeWorkflows workflows = VardeWorkflows.of(code);
        try (Varde varde = Varde.builder(db.dataSource())
            .migrateSchema(false)
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .configure(workflows)
            .build(); VardeTester tester = VardeTester.of(varde)) {
            tester.setManualProcessing(true);
            varde.start();
            work.accept(workflows, WorkflowTester.of(workflows, tester));
        }
    }

    private <P extends Payment> WorkflowHandler<String, String> pay(Workflow.Key<P> key, P payment) {
        return Workflow.forSpec(Pay.class)
            .step("choose", key, (_, _) -> {
                chosen.incrementAndGet();
                return payment;
            })
            .await("go", Go.class)
            .returns((run, ctx) -> run.input() + " paid with " + ctx.require(run, key) + " for "
                + ctx.require(run, Go.class).who());
    }

    @Test
    void aRunWhoseStoredValueNoLongerFitsIsStuckUntilTheCodeIsFixed() {
        AtomicReference<UUID> started = new AtomicReference<>();
        release(pay(PAYMENT, new Card("4242")), (_, tester) -> {
            RunHandle<String> run = tester.start(Pay.class, "order-1", "anna");
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            started.set(run.id());
        });
        UUID id = started.get();

        // The next release thinks that every payment is an invoice
        release(pay(INVOICE, new Invoice("Main Street")), (workflows, tester) -> {
            WorkflowAdmin admin = workflows.admin();
            workflows.signal(id, new Go("bo"));
            tester.driveAll();

            WorkflowAdmin.RunInfo stuck = admin.run(id).orElseThrow();
            assertThat(stuck.status()).isEqualTo(RunStatus.STUCK);
            assertThat(stuck.error()).isNotNull();
            assertThat(stuck.error().message())
                .contains(Card.class.getName(), "which is not a " + Invoice.class.getName());
            assertThat(admin.statusCounts())
                .containsEntry(WorkflowDescriptor.nameOf(Pay.class), Map.of(RunStatus.STUCK, 1L));

            assertThat(admin.revive(id)).isTrue();
            tester.driveAll();
            assertThat(admin.run(id).orElseThrow().status()).as("the same code again").isEqualTo(RunStatus.STUCK);
        });

        release(pay(CARD, new Card("other")), (workflows, tester) -> {
            assertThat(workflows.admin().revive(id)).isTrue();
            RunHandle<String> run = workflows.run(Pay.class, id).orElseThrow();
            tester.drive(run);
            assertThat(run.outcome()).contains(new RunOutcome.Completed<>("anna paid with Card[number=4242] for bo"));
            assertThat(workflows.admin().revive(id)).as("a finished run").isFalse();
        });
        assertThat(chosen).as("the step ran once").hasValue(1);
    }

    record Stop() {}

    private WorkflowHandler<String, String> waitFor(Wait wait) {
        return Workflow.forSpec(Pay.class)
            .awaitAny("wait", wait, Wait.timer(Duration.ofDays(1)))
            .await("go", Go.class)
            .returns((run, ctx) -> String.valueOf(ctx.require(run, WaitResult.class)));
    }

    @Test
    void aRunThatGotASignalWhichItsStepNoLongerWaitsForIsStuckAndSaysWhy() {
        AtomicReference<UUID> started = new AtomicReference<>();
        release(waitFor(Wait.signal(Stop.class)), (workflows, tester) -> {
            RunHandle<String> run = tester.start(Pay.class, "order-2", "anna");
            workflows.signal(run.id(), new Stop());
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            started.set(run.id());
        });
        UUID id = started.get();

        release(waitFor(Wait.signal(Card.class)), (workflows, tester) -> {
            workflows.signal(id, new Go("bo"));
            tester.driveAll();

            WorkflowAdmin.RunInfo stuck = workflows.admin().run(id).orElseThrow();
            assertThat(stuck.status()).isEqualTo(RunStatus.STUCK);
            assertThat(stuck.error()).isNotNull();
            assertThat(stuck.error().message()).contains("wait", "no longer waits for");
        });
    }
}
