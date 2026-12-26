package io.github.khopland.varde.quarkus.deployment;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.quarkus.VardeScheduled;
import io.github.khopland.varde.quarkus.VardeTask;
import io.github.khopland.varde.quarkus.VardeWorkflow;
import io.github.khopland.varde.workflow.Flow;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.transaction.Transactional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The build tells of all methods that can't be handlers at once. */
class InvalidHandlersTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.varde.recurring.enabled", "false")
        .assertException(error -> assertThat(error)
            .hasMessageContaining("Bad.isStatic is static, but has @VardeTask")
            .hasMessageContaining("Bad.isPrivate is private, but has @VardeTask")
            .hasMessageContaining("Bad.returnsText returns String, but has @VardeTask")
            .hasMessageContaining("Bad.takesTwo takes more than one payload or task")
            .hasMessageContaining("Bad.noTopic has @VardeTask without a topic")
            .hasMessageContaining("Bad.twoTopics sets both a TopicSpec and a topic name")
            .hasMessageContaining("Bad.twoNames has one name in @VardeTask and another in @VardeName")
            .hasMessageContaining("Bad.twoAnnotations has more than one of Varde's annotations")
            .hasMessageContaining("Bad.payloadInSchedule takes a payload, but has @VardeScheduled")
            .hasMessageContaining("Bad.noTime needs either cron or fixedRate")
            .hasMessageContaining("Bad.noScheduler has @VardeScheduled, which needs varde-recurring")
            .hasMessageContaining("Bad.noFlow takes no Flow")
            .hasMessageContaining("Bad.twoInputs takes more than a Flow and one input")
            .hasMessageContaining("Bad.noWorkflowName needs either a name or a spec")
            .hasMessageContaining("VRD-E306")
            .hasMessageContaining("Bad.transactional has @VardeWorkflow, so it can't be @Transactional")
            .hasMessageContaining("io.github.khopland.varde.quarkus.deployment.InvalidHandlersTest$Bad.takesTwo(String, Integer)"));

    interface Mail extends TopicSpec<String> {}

    static class Bad {
        @VardeTask(name = "a")
        static void isStatic() {}

        @VardeTask(name = "a")
        private void isPrivate() {}

        @VardeTask(name = "a")
        String returnsText() {
            return "";
        }

        @VardeTask(name = "a")
        void takesTwo(String a, Integer b) {}

        @VardeTask
        void noTopic() {}

        @VardeTask(value = Mail.class, name = "a")
        void twoTopics() {}

        @VardeTask(name = "a")
        @VardeName("b")
        void twoNames() {}

        @VardeTask(name = "a")
        @VardeScheduled(cron = "* * * * *")
        void twoAnnotations() {}

        @VardeScheduled(cron = "* * * * *")
        void payloadInSchedule(String payload) {}

        @VardeScheduled
        void noTime() {}

        @VardeScheduled(cron = "* * * * *")
        void noScheduler(Task<Void> task) {}

        @VardeWorkflow("a")
        void noFlow(String input) {}

        @VardeWorkflow("a")
        void twoInputs(String a, String b, Flow flow) {}

        @VardeWorkflow
        void noWorkflowName(Flow flow) {}

        @VardeWorkflow("a")
        @Transactional
        void transactional(Flow flow) {}
    }

    @Test
    void theBuildFails() {
        throw new AssertionError("The application started");
    }
}
