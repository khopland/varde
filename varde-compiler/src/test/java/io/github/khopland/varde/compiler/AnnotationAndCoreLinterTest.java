package io.github.khopland.varde.compiler;

import java.util.List;

import org.junit.jupiter.api.Test;

import static io.github.khopland.varde.compiler.CompilerTestHarness.SourceFile;
import static io.github.khopland.varde.compiler.CompilerTestHarness.compile;
import static org.assertj.core.api.Assertions.assertThat;

class AnnotationAndCoreLinterTest {

    @Test
    void detectsTransactionalAndSignatureErrorsOnVardeWorkflow() {
        var result = compile(new SourceFile("com.acme.BadSpringWorkflows", """
            package com.acme;

            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.spring.VardeWorkflow;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.WorkflowSpec;
            import org.springframework.transaction.annotation.Propagation;
            import org.springframework.transaction.annotation.Transactional;

            @Transactional
            public class BadSpringWorkflows {

                @VardeName("order-flow")
                public interface OrderFlow extends WorkflowSpec<String, Integer> {}

                @VardeWorkflow(spec = OrderFlow.class)
                public Integer inheritedTx(String input, Flow flow) {
                    return 1;
                }

                @VardeWorkflow(spec = OrderFlow.class)
                @Transactional(propagation = Propagation.NOT_SUPPORTED)
                public String wrongReturn(Integer wrongInput, Flow flow) {
                    return "bad";
                }

                @VardeWorkflow("missing-flow")
                @Transactional(propagation = Propagation.NOT_SUPPORTED)
                public void noFlow(String input) {}
            }
            """));

        assertThat(result.success()).isFalse();
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:transactional-workflow]") && m.contains("inheritedTx"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:workflow-signature]") && m.contains("wrongReturn"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:workflow-signature]") && m.contains("noFlow"));
    }

    @Test
    void detectsVardeTaskAndVardeScheduledErrors() {
        var result = compile(new SourceFile("com.acme.BadTasks", """
            package com.acme;

            import io.github.khopland.varde.TopicSpec;
            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.spring.VardeScheduled;
            import io.github.khopland.varde.spring.VardeTask;

            public class BadTasks {

                @VardeName("emails")
                public interface SendEmail extends TopicSpec<String> {}

                @VardeTask(SendEmail.class)
                public String badReturnAndPayload(Integer wrong) {
                    return "nope";
                }

                @VardeScheduled(cron = "0 0 7 * * ?", zone = "Not/A_Zone")
                public void badCronAndZone() {}

                @VardeScheduled(cron = "0 7 * * *", fixedRate = "15m")
                public void bothCronAndRate() {}

                @VardeScheduled(cron = "${app.cron}")
                public void placeholderIsAllowed() {}
            }
            """));

        assertThat(result.success()).isFalse();
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:task-signature]") && m.contains("badReturnAndPayload"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:scheduled-signature]") && m.contains("'?'"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:scheduled-signature]") && m.contains("Not/A_Zone"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:scheduled-signature]") && m.contains("bothCronAndRate"));
        assertThat(result.errors()).noneMatch(m -> m.contains("placeholderIsAllowed"));
    }

    /** The annotations are made here, as the Quarkus extension isn't on this module's class path. */
    @Test
    void checksTheQuarkusExtensionsAnnotationsToo() {
        var result = compile(
            quarkus("VardeTask", "Class<?> value() default Void.class; String name() default \"\";"),
            quarkus("VardeScheduled", "String cron() default \"\"; String fixedRate() default \"\"; String zone() default \"UTC\";"),
            quarkus("VardeWorkflow", "String value() default \"\"; Class<?>[] spec() default {};"),
            new SourceFile("com.acme.BadBeans", """
                package com.acme;

                import io.github.khopland.varde.TopicSpec;
                import io.github.khopland.varde.VardeName;
                import io.github.khopland.varde.quarkus.VardeScheduled;
                import io.github.khopland.varde.quarkus.VardeTask;
                import io.github.khopland.varde.quarkus.VardeWorkflow;

                public class BadBeans {

                    @VardeName("emails")
                    public interface SendEmail extends TopicSpec<String> {}

                    @VardeTask(SendEmail.class)
                    public void wrongPayload(Integer wrong) {}

                    @VardeScheduled(cron = "0 7 * * *", fixedRate = "15m")
                    public void bothCronAndRate() {}

                    @VardeWorkflow("missing-flow")
                    public void noFlow(String input) {}
                }
                """));

        assertThat(result.success()).isFalse();
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:task-signature]") && m.contains("wrongPayload"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:scheduled-signature]") && m.contains("bothCronAndRate"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:workflow-signature]") && m.contains("noFlow"));
    }

    private static SourceFile quarkus(String annotation, String members) {
        return new SourceFile("io.github.khopland.varde.quarkus." + annotation, "package io.github.khopland.varde.quarkus;\n"
            + "@java.lang.annotation.Target(java.lang.annotation.ElementType.METHOD) public @interface " + annotation + " { " + members + " }");
    }

    @Test
    void detectsMissingDuplicateAndInvalidVardeNames() {
        var result = compile(
            List.of("-Avarde.severity.missing_name=ERROR"),
            new SourceFile("com.acme.Names", """
                package com.acme;

                import io.github.khopland.varde.TopicSpec;
                import io.github.khopland.varde.VardeName;

                public class Names {
                    public interface UnnamedTopic extends TopicSpec<String> {}

                    @VardeName("same-name")
                    public interface FirstTopic extends TopicSpec<String> {}

                    @VardeName("same-name")
                    public interface SecondTopic extends TopicSpec<String> {}

                    @VardeName("bad name with spaces")
                    public interface BadNameTopic extends TopicSpec<String> {}
                }
                """)
        );

        assertThat(result.success()).isFalse();
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:missing-name]") && m.contains("UnnamedTopic"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:duplicate-name]") && m.contains("same-name"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:invalid-name]") && m.contains("BadNameTopic"));
    }

    @Test
    void detectsRawTypeRefAndNonSerializablePayload() {
        var result = compile(new SourceFile("com.acme.CoreProblems", """
            package com.acme;

            import io.github.khopland.varde.TopicSpec;
            import io.github.khopland.varde.TypeRef;
            import io.github.khopland.varde.VardeName;

            public class CoreProblems {

                public static class NoDefaultCtor {
                    private final String value;
                    public NoDefaultCtor(String value) { this.value = value; }
                }

                @VardeName("bad-payload")
                public interface BadPayloadTopic extends TopicSpec<NoDefaultCtor> {}

                @SuppressWarnings("rawtypes")
                public <T> void typeRefs() {
                    TypeRef raw = new TypeRef() {};
                    TypeRef<T> tv = new TypeRef<T>() {};
                }
            }
            """));

        assertThat(result.success()).isFalse();
        assertThat(result.errors().stream().filter(m -> m.contains("[varde:raw-type-ref]")).count()).isEqualTo(2);
        assertThat(result.warnings()).anyMatch(m -> m.contains("[varde:non-serializable-payload]") && m.contains("NoDefaultCtor"));
    }
}
