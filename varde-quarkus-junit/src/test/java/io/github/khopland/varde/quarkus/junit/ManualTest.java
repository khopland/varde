package io.github.khopland.varde.quarkus.junit;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import io.github.khopland.varde.junit.CrashTest;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.workflow.RunHandle;
import io.github.khopland.varde.workflow.RunOutcome;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowTester;

import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/** Nothing runs before the test says so, and nothing is left for the next one. */
@QuarkusTest
@VardeTest(processing = VardeTest.Processing.MANUAL)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ManualTest {
    @Inject
    Shop shop;
    @Inject
    Varde varde;
    @Inject
    VardeTester tester;
    @Inject
    VardeWorkflows workflows;
    @Inject
    WorkflowTester flows;

    @Test
    @Order(1)
    void aTaskWaitsForTheTestToDrainIt() {
        shop.order("a");
        tester.assertPushed(Shop.Receipts.class, 1);
        assertThat(shop.receipts("a")).isZero();
        tester.drain(Shop.Receipts.class);
        tester.assertSucceeded(Shop.Receipts.class, "a");
        assertThat(shop.receipts("a")).isEqualTo(1);
        shop.order("left");
        workflows.start("reminder", "same-key", null, Void.class);
        tester.advanceClock(Duration.ofDays(400));
    }

    @Test
    @Order(2)
    void theNextTestStartsAfresh() {
        tester.assertNothingPushed(Shop.Receipts.class);
        assertThat(varde.admin().searchByIdentifier("left", 1)).isEmpty();
        assertThat(workflows.start("reminder", "same-key", null, Void.class).created()).isTrue();
    }

    @Test
    void theClockMovesSchedulesAndWorkflows() {
        tester.advanceClock(Duration.ofDays(1));
        tester.drain("scheduled.nightly");
        assertThat(shop.seen()).contains("nightly");
        RunHandle<Void> run = workflows.start("reminder", "r-1", null, Void.class);
        assertThat(flows.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(null));
        assertThat(shop.seen()).contains("reminded");
    }

    @Test
    void aCrashAtEveryStatementIsSurvived() {
        assertThat(tester.assertSurvivesEveryCrash(
            run -> TaskDraft.of(Shop.Receipts.class, "crash-" + run, "crash-" + run),
            run -> assertThat(shop.receipts("crash-" + run)).isGreaterThanOrEqualTo(1)).toString())
            .contains("insert into receipt");
    }

    @Nested
    class InANestedClass {
        @Test
        void theTesterWorksToo() {
            shop.order("nested");
            tester.drain(Shop.Receipts.class);
            assertThat(shop.receipts("nested")).isEqualTo(1);
        }
    }
}
