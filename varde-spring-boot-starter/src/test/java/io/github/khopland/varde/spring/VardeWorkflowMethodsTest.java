package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.spring.test.VardeTest;
import io.github.khopland.varde.workflow.Flow;
import io.github.khopland.varde.workflow.RunHandle;
import io.github.khopland.varde.workflow.RunOutcome;
import io.github.khopland.varde.workflow.RunStatus;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowSpec;
import io.github.khopland.varde.workflow.WorkflowTester;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Lazy;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link VardeWorkflow} methods on beans. */
@SpringBootTest(classes = VardeWorkflowMethodsTest.App.class)
@VardeTest(processing = VardeTest.Processing.MANUAL)
class VardeWorkflowMethodsTest {

    record OrderRequest(String customer, boolean isNew) {}

    record Approval(String by) {}

    record Receipt(String customer, int charge) {}

    interface Greeting extends WorkflowSpec<String, String> {}

    static class Orders {
        final List<String> did = new CopyOnWriteArrayList<>();

        @VardeWorkflow("method-order")
        Receipt fulfil(OrderRequest order, Flow flow) {
            if (order.isNew()) {
                flow.await("approval", Approval.class, Duration.ofDays(2));
            }
            int charge = flow.step("charge", () -> {
                did.add("charge " + order.customer());
                return 42;
            });
            flow.sleep(Duration.ofHours(1));
            return flow.transact("paid", conn -> new Receipt(order.customer(), charge));
        }

        @VardeWorkflow("method-nothing")
        public void nothing(Flow flow) {
            flow.step("work", () -> {
                did.add("nothing");
            });
        }
    }

    /** Its bean is a proxy, and is lazy. */
    @Transactional
    static class Greetings {
        @VardeWorkflow(spec = Greeting.class)
        @Transactional(propagation = Propagation.NOT_SUPPORTED)
        public String greet(Flow flow, String name) {
            flow.sleep(Duration.ofHours(1));
            return "hello " + name;
        }
    }

    @Autowired VardeWorkflows workflows;
    @Autowired WorkflowTester tester;
    @Autowired Orders orders;

    @Test
    void aMethodIsAWorkflowThatIsStartedByItsName() {
        orders.did.clear();
        RunHandle<Receipt> run = workflows.start("method-order", "o-1", new OrderRequest("anna", true), Receipt.class);
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        run.signal(new Approval("bo"));

        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(new Receipt("anna", 42)));
        assertThat(orders.did).containsExactly("charge anna");
        assertThat(tester.runToEnd(workflows.start("method-nothing", "n-1", null, Void.class)))
            .isEqualTo(new RunOutcome.Completed<>(null));
    }

    @Test
    void aMethodWithASpecIsStartedByItThroughTheBeansProxy() {
        assertThat(tester.runToEnd(tester.start(Greeting.class, "g-1", "anna"))).isEqualTo(new RunOutcome.Completed<>("hello anna"));
    }

    static class NoFlow {
        @VardeWorkflow("no-flow")
        void run(String input) {}
    }

    static class TwoInputs {
        @VardeWorkflow("two-inputs")
        void run(String a, String b, Flow flow) {}
    }

    static class InTransaction {
        @VardeWorkflow("in-transaction")
        @Transactional
        void run(Flow flow) {}
    }

    static class NoName {
        @VardeWorkflow
        void run(Flow flow) {}
    }

    static class WrongType {
        @VardeWorkflow(spec = Greeting.class)
        String run(Integer input, Flow flow) {
            return "";
        }
    }

    static class WrongResult {
        @VardeWorkflow(spec = Greeting.class)
        void run(String input, Flow flow) {}
    }

    static class BadName {
        @VardeWorkflow("not a name")
        void run(Flow flow) {}
    }

    @Test
    void aMethodThatCantBeAWorkflowFailsTheStart() {
        refuses(new NoFlow(), "NoFlow.run takes no Flow");
        refuses(new TwoInputs(), "more than a Flow and one input");
        refuses(new InTransaction(), "is @Transactional");
        refuses(new NoName(), "either a name or a spec");
        refuses(new WrongType(), "takes java.lang.Integer, but its workflow Greeting takes java.lang.String");
        refuses(new WrongResult(), "returns java.lang.Void, but its workflow Greeting returns java.lang.String");
        refuses(new BadName(), "Invalid name 'not a name'");
    }

    private static void refuses(Object bean, String message) {
        assertThatThrownBy(() -> new VardeWorkflowMethods().postProcessAfterInitialization(bean, "bean"))
            .isInstanceOf(VardeSetupException.class).hasMessageContaining(message);
    }

    @SpringBootApplication
    static class App {
        @Bean
        Orders orders() {
            return new Orders();
        }

        @Bean
        @Lazy
        Greetings greetings() {
            return new Greetings();
        }
    }
}
