package io.github.khopland.varde.spring.test;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.crypto.PostgresKeyStore;
import io.github.khopland.varde.crypto.SubjectShreddedException;
import io.github.khopland.varde.flow.Flow;
import io.github.khopland.varde.flow.FlowAdmin;
import io.github.khopland.varde.flow.FlowTester;
import io.github.khopland.varde.flow.KeyUniqueness;
import io.github.khopland.varde.flow.RunHandle;
import io.github.khopland.varde.flow.RunOutcome;
import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.flow.WorkflowHandler;
import io.github.khopland.varde.flow.WorkflowOptions;

import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code @VardeTest} with {@code varde-flow} and {@code varde-crypto}: a {@link FlowTester} bean, and a reset between
 * methods that also wipes workflow runs and subject keys, so the second method can reuse a business key that is
 * unique forever and a subject the first method shredded, in the same cached context.
 */
@SpringBootTest(
    classes = VardeTestFlowAndCryptoResetTest.App.class,
    properties = {
        "varde.crypto.keks.k1=AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
        "varde.crypto.subject-hash-key=AwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwM="
    }
)
@VardeTest(processing = VardeTest.Processing.MANUAL)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class VardeTestFlowAndCryptoResetTest {

    static final AtomicInteger RUNS = new AtomicInteger();
    static final AtomicReference<UUID> FIRST_RUN = new AtomicReference<>();

    /** Named {@code once}: a business key may start it a single time, ever. */
    static class OnceWorkflow implements WorkflowHandler<String, String> {
        @Override
        public void configure(WorkflowOptions.Builder options) {
            options.keyUniqueness(KeyUniqueness.FOREVER);
        }

        @Override
        public String run(Flow flow, String input) {
            RUNS.incrementAndGet();
            return "done " + input;
        }
    }

    @Autowired FlowTester flowTester;
    @Autowired VardeFlows flows;
    @Autowired PostgresKeyStore keyStore;

    @Test
    @Order(1)
    void firstMethodRunsTheWorkflowAndShredsTheSubject() {
        RunHandle<String> run = flowTester.start(OnceWorkflow.class, "order-1", "a");
        assertThat(flowTester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("done a"));
        FIRST_RUN.set(run.id());

        keyStore.activeKeyFor("alice");
        keyStore.shred("alice");
        assertThatThrownBy(() -> keyStore.activeKeyFor("alice")).isInstanceOf(SubjectShreddedException.class);
    }

    @Test
    @Order(2)
    void secondMethodStartsFromCleanFlowAndKeyTables() {
        assertThat(FIRST_RUN.get()).as("the first method ran").isNotNull();
        assertThat(flows.admin().countRuns(FlowAdmin.RunQuery.all())).isZero();

        RunHandle<String> run = flowTester.start(OnceWorkflow.class, "order-1", "b");
        assertThat(run.id()).isNotEqualTo(FIRST_RUN.get());
        assertThat(flowTester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("done b"));
        assertThat(RUNS).hasValue(2);
        assertThat(flows.admin().countRuns(FlowAdmin.RunQuery.all())).isEqualTo(1);

        // The shredded subject's tombstone is gone, so it gets a fresh key
        assertThat(keyStore.activeKeyFor("alice").keyVersion()).isEqualTo(1);
    }

    @SpringBootApplication
    static class App {
        @Bean
        OnceWorkflow onceWorkflow() {
            return new OnceWorkflow();
        }
    }
}
