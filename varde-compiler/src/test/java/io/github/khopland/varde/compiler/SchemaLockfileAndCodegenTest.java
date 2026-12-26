package io.github.khopland.varde.compiler;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static io.github.khopland.varde.compiler.CompilerTestHarness.SourceFile;
import static io.github.khopland.varde.compiler.CompilerTestHarness.compile;
import static org.assertj.core.api.Assertions.assertThat;

class SchemaLockfileAndCodegenTest {

    @Test
    void schemaLockfileDetectsBreakingAndAllowsCompatibleChanges(@TempDir Path tempDir) throws Exception {
        Path lockfile = tempDir.resolve("varde-schemas.lock.json");

        // 1. Baseline compile in update mode writes the lockfile
        SourceFile v1 = new SourceFile("com.acme.OrdersV1", """
            package com.acme;

            import io.github.khopland.varde.TopicSpec;
            import io.github.khopland.varde.VardeName;

            public class OrdersV1 {
                public enum Status { NEW, PAID }
                public record OrderPayload(String orderId, Status status) {}

                @VardeName("orders")
                public interface OrdersTopic extends TopicSpec<OrderPayload> {}
            }
            """);

        var updateRes = compile(
            List.of("-Avarde.schema.lockfile=" + lockfile, "-Avarde.schema.mode=update"),
            v1
        );
        assertThat(updateRes.success()).isTrue();
        assertThat(lockfile).exists();
        String json = Files.readString(lockfile);
        assertThat(json).contains("\"orders\"").contains("\"orderId\"").contains("\"PAID\"");

        // 2. Compatible evolution: add @Nullable field and rename with @JsonAlias
        SourceFile v2Compatible = new SourceFile("com.acme.OrdersV1", """
            package com.acme;

            import com.fasterxml.jackson.annotation.JsonAlias;
            import io.github.khopland.varde.TopicSpec;
            import io.github.khopland.varde.VardeName;
            import org.jspecify.annotations.Nullable;

            public class OrdersV1 {
                public enum Status { NEW, PAID }
                public record OrderPayload(
                    @JsonAlias("orderId") String id,
                    Status status,
                    @Nullable String couponCode
                ) {}

                @VardeName("orders")
                public interface OrdersTopic extends TopicSpec<OrderPayload> {}
            }
            """);

        var compatRes = compile(
            List.of("-Avarde.schema.lockfile=" + lockfile, "-Avarde.schema.mode=check"),
            v2Compatible
        );
        assertThat(compatRes.errors()).isEmpty();
        assertThat(compatRes.success()).isTrue();

        // 3. Breaking evolution: drop orderId without alias, add non-nullable field, remove enum constant
        SourceFile v3Breaking = new SourceFile("com.acme.OrdersV1", """
            package com.acme;

            import io.github.khopland.varde.TopicSpec;
            import io.github.khopland.varde.VardeName;

            public class OrdersV1 {
                public enum Status { NEW }
                public record OrderPayload(String renamedId, Status status, int requiredCount) {}

                @VardeName("orders")
                public interface OrdersTopic extends TopicSpec<OrderPayload> {}
            }
            """);

        var breakingRes = compile(
            List.of("-Avarde.schema.lockfile=" + lockfile, "-Avarde.schema.mode=check"),
            v3Breaking
        );
        assertThat(breakingRes.success()).isFalse();
        assertThat(breakingRes.errors()).anyMatch(m -> m.contains("[varde:schema-breaking-change]") && m.contains("orderId"));
        assertThat(breakingRes.errors()).anyMatch(m -> m.contains("[varde:schema-breaking-change]") && m.contains("requiredCount"));
        assertThat(breakingRes.errors()).anyMatch(m -> m.contains("[varde:schema-breaking-change]") && m.contains("PAID"));
    }

    @Test
    void generatesTypedTopicAndWorkflowClientsWithSignalsAndQueries() {
        var result = compile(
            List.of("-Avarde.codegen=true"),
            new SourceFile("com.acme.Specs", """
                package com.acme;

                import io.github.khopland.varde.TopicSpec;
                import io.github.khopland.varde.VardeName;
                import io.github.khopland.varde.spring.VardeWorkflow;
                import io.github.khopland.varde.workflow.Flow;
                import io.github.khopland.varde.workflow.WorkflowSpec;

                public class Specs {
                    public record Signup(String userId) {}
                    public record OrderReq(String orderId) {}
                    public record Receipt(String txId) {}
                    public record Approval(String by) {}
                    public record Stage(String name) {}

                    @VardeName("welcome-email")
                    public interface SendWelcomeEmail extends TopicSpec<Signup> {}

                    @VardeName("order-flow")
                    public interface OrderFlow extends WorkflowSpec<OrderReq, Receipt> {}

                    @VardeWorkflow(spec = OrderFlow.class)
                    public Receipt fulfil(OrderReq req, Flow flow) {
                        flow.publish(new Stage("awaiting-approval"));
                        Approval approval = flow.await("approval", Approval.class);
                        return flow.step("receipt", () -> new Receipt(req.orderId() + ":" + approval.by()));
                    }
                }
                """)
        );

        assertThat(result.errors()).isEmpty();
        assertThat(result.success()).isTrue();

        String topicClient = result.readGeneratedSource("com/acme/SendWelcomeEmailClient.java");
        assertThat(topicClient)
            .contains("public final class SendWelcomeEmailClient")
            .contains("public PushResult push(String identifier, com.acme.Specs.Signup payload)")
            .contains("public PushResult coalesce(String identifier, com.acme.Specs.Signup payload)");

        String wfClient = result.readGeneratedSource("com/acme/OrderFlowClient.java");
        assertThat(wfClient)
            .contains("public final class OrderFlowClient")
            .contains("public OrderFlowRun start(String businessKey, com.acme.Specs.OrderReq input)");

        String wfRun = result.readGeneratedSource("com/acme/OrderFlowRun.java");
        assertThat(wfRun)
            .contains("public final class OrderFlowRun")
            .contains("public SignalDelivery signalApproval(com.acme.Specs.Approval payload)")
            .contains("public SignalDelivery signalApproval(com.acme.Specs.Approval payload, String dedupKey)")
            .contains("public Optional<com.acme.Specs.Stage> queryStage()");
    }
}
