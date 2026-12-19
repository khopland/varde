package io.github.khopland.varde.spring.test;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowAdmin;
import io.github.khopland.varde.workflow.WorkflowTester;
import io.github.khopland.varde.workflow.KeyUniqueness;
import io.github.khopland.varde.workflow.RunHandle;
import io.github.khopland.varde.workflow.RunOutcome;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowOptions;

import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code @VardeTest} with {@code varde-workflow}: a {@link WorkflowTester} bean, and a reset between
 * methods that also wipes workflow runs, so the second method can reuse a business key that is
 * unique forever in the same cached context.
 */
@SpringBootTest(classes = VardeTestWorkflowResetTest.App.class)
@VardeTest(processing = VardeTest.Processing.MANUAL)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class VardeTestWorkflowResetTest {

    static final AtomicInteger RUNS = new AtomicInteger();
    static final AtomicReference<UUID> FIRST_RUN = new AtomicReference<>();

    /** Named {@code once}: a business key may start it a single time, ever. */
    static class OnceWorkflow implements WorkflowHandler<String, String> {
        @Override
        public void configure(WorkflowOptions.Builder options) {
            options.keyUniqueness(KeyUniqueness.FOREVER);
        }

        @Override
        public Workflow<String, String> workflow(Workflow.Builder<String, String> steps) {
            return steps
                .doStep("count", (_, _) -> RUNS.incrementAndGet())
                .returns((run, _) -> "done " + run.input());
        }
    }

    @Autowired WorkflowTester flowTester;
    @Autowired VardeWorkflows flows;

    @Test
    @Order(1)
    void firstMethodRunsTheWorkflow() {
        RunHandle<String> run = flowTester.start(OnceWorkflow.class, "order-1", "a");
        assertThat(flowTester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("done a"));
        FIRST_RUN.set(run.id());
    }

    @Test
    @Order(2)
    void secondMethodStartsFromCleanFlowTables() {
        assertThat(FIRST_RUN.get()).as("the first method ran").isNotNull();
        assertThat(flows.admin().countRuns(WorkflowAdmin.RunQuery.all())).isZero();

        RunHandle<String> run = flowTester.start(OnceWorkflow.class, "order-1", "b");
        assertThat(run.id()).isNotEqualTo(FIRST_RUN.get());
        assertThat(flowTester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("done b"));
        assertThat(RUNS).hasValue(2);
        assertThat(flows.admin().countRuns(WorkflowAdmin.RunQuery.all())).isEqualTo(1);
    }

    @SpringBootApplication
    static class App {
        @Bean
        OnceWorkflow onceWorkflow() {
            return new OnceWorkflow();
        }
    }
}
