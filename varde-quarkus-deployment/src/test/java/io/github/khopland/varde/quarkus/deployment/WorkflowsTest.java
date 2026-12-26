package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.await;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.quarkus.VardeWorkflow;
import io.github.khopland.varde.quarkus.VardeWorkflowConfigurer;
import io.github.khopland.varde.workflow.Flow;
import io.github.khopland.varde.workflow.RunHandle;
import io.github.khopland.varde.workflow.RunOutcome;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowSpec;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.RequestScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** {@link VardeWorkflow} methods, and options from the configuration. */
class WorkflowsTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideRuntimeConfigKey("quarkus.varde.workflow.defaults.concurrency", "3")
        .overrideRuntimeConfigKey("quarkus.varde.workflow.workflows.method-order.key-uniqueness", "while-open")
        .overrideRuntimeConfigKey("quarkus.varde.workflow.workflows.method-order.retry.initial-delay", "10ms");

    static final List<String> SEEN = new CopyOnWriteArrayList<>();

    record OrderRequest(String customer, boolean isNew) {}

    record Approval(String by) {}

    record Receipt(String customer, int charge) {}

    interface Greeting extends WorkflowSpec<String, String> {}

    @RequestScoped
    static class PerRequest {
        private int count;

        int next() {
            return ++count;
        }
    }

    static class Orders {
        @Inject
        PerRequest request;

        @VardeWorkflow("method-order")
        Receipt fulfil(OrderRequest order, Flow flow) {
            if (order.isNew()) {
                flow.await("approval", Approval.class, Duration.ofDays(2));
            }
            int charge = flow.step("charge", () -> {
                SEEN.add("charge " + order.customer() + " " + request.next());
                if (SEEN.stream().filter(seen -> seen.startsWith("charge " + order.customer())).count() == 1) {
                    throw new IllegalStateException("fails once");
                }
                return 42;
            });
            return flow.transact("paid", _ -> new Receipt(order.customer(), charge));
        }

        @VardeWorkflow("method-nothing")
        void nothing(Flow flow) {
            flow.step("work", () -> {
                SEEN.add("nothing");
            });
        }
    }

    /** Has an interceptor and a client proxy. */
    @ApplicationScoped
    @Transactional
    static class Greetings {
        @VardeWorkflow(spec = Greeting.class)
        @Transactional(Transactional.TxType.NOT_SUPPORTED)
        String greet(Flow flow, String name) {
            return flow.step("greet", () -> "hello " + name);
        }

        @Produces
        @Singleton
        VardeWorkflowConfigurer configurer() {
            return _ -> SEEN.add("configured");
        }
    }

    @Inject
    VardeWorkflows workflows;

    private static <O> RunOutcome<O> end(RunHandle<O> run) {
        await("the end of " + run, () -> run.outcome().isPresent());
        return run.outcome().orElseThrow();
    }

    @Test
    void aMethodIsAWorkflowThatIsStartedByItsName() {
        RunHandle<Receipt> run = workflows.start("method-order", "o-1", new OrderRequest("anna", true), Receipt.class);
        run.signal(new Approval("bo"));
        assertThat(end(run)).isEqualTo(new RunOutcome.Completed<>(new Receipt("anna", 42)));
        assertThat(SEEN).contains("charge anna 1").doesNotContain("charge anna 2");
        assertThat(end(workflows.start("method-nothing", "n-1", null, Void.class))).isEqualTo(new RunOutcome.Completed<>(null));
    }

    @Test
    void aMethodWithASpecIsStartedByItThroughTheBeansProxy() {
        assertThat(end(workflows.start(Greeting.class, "g-1", "anna"))).isEqualTo(new RunOutcome.Completed<>("hello anna"));
    }

    @Test
    void aConfigurerIsUsed() {
        assertThat(SEEN).contains("configured");
    }
}
