package io.github.khopland.varde.compiler.codegen;

import io.github.khopland.varde.compiler.Diagnostics;
import io.github.khopland.varde.compiler.DiscoveredModel;
import io.github.khopland.varde.compiler.VardeTypes;

import java.io.IOException;
import java.io.Writer;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Set;

import javax.annotation.processing.Filer;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.PackageElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeMirror;
import javax.tools.JavaFileObject;

import org.jspecify.annotations.Nullable;

/**
 * Opt-in ({@code -Avarde.codegen=true}) typed client generator for {@code TopicSpec} and
 * {@code WorkflowSpec} interfaces, including compile-time-checked signal and query helpers
 * discovered from workflow {@code flow.await(...)} and {@code flow.publish(...)} calls.
 */
public final class ClientGenerator {

    private final Filer filer;
    private final VardeTypes vardeTypes;
    private final Diagnostics diagnostics;
    private final @Nullable String packageOverride;
    private final Set<String> generatedTypes = new HashSet<>();

    public ClientGenerator(
        Filer filer,
        VardeTypes vardeTypes,
        Diagnostics diagnostics,
        @Nullable String packageOverride
    ) {
        this.filer = filer;
        this.vardeTypes = vardeTypes;
        this.diagnostics = diagnostics;
        this.packageOverride = (packageOverride != null && !packageOverride.isBlank()) ? packageOverride.trim() : null;
    }

    public void generate(DiscoveredModel model) {
        for (DiscoveredModel.TopicEntry topic : model.topics().values()) {
            if (topic.specType().getKind() == ElementKind.INTERFACE) {
                generateTopicClient(topic);
            }
        }
        for (DiscoveredModel.WorkflowEntry wf : model.workflows().values()) {
            if (wf.specType() != null && wf.specType().getKind() == ElementKind.INTERFACE) {
                generateWorkflowClient(wf, wf.specType());
            }
        }
    }

    private void generateTopicClient(DiscoveredModel.TopicEntry topic) {
        TypeElement spec = topic.specType();
        String pkg = targetPackage(spec);
        String clientName = spec.getSimpleName() + "Client";
        String fqn = pkg.isEmpty() ? clientName : pkg + "." + clientName;
        if (!generatedTypes.add(fqn)) {
            return;
        }
        String specFqn = spec.getQualifiedName().toString();
        String payloadType = topic.payloadType() != null ? topic.payloadType().toString() : "java.lang.Void";

        StringBuilder sb = new StringBuilder();
        if (!pkg.isEmpty()) {
            sb.append("package ").append(pkg).append(";\n\n");
        }
        sb.append("import io.github.khopland.varde.PushResult;\n");
        sb.append("import io.github.khopland.varde.TaskDraft;\n");
        sb.append("import io.github.khopland.varde.Varde;\n");
        sb.append("import java.sql.Connection;\n");
        sb.append("import java.util.Objects;\n");
        sb.append("import javax.annotation.processing.Generated;\n\n");
        sb.append("@Generated(\"io.github.khopland.varde.compiler.VardeCompilerProcessor\")\n");
        sb.append("public final class ").append(clientName).append(" {\n\n");
        sb.append("    private final Varde varde;\n\n");
        sb.append("    public ").append(clientName).append("(Varde varde) {\n");
        sb.append("        this.varde = Objects.requireNonNull(varde, \"varde\");\n");
        sb.append("    }\n\n");

        if (topic.keyOnly()) {
            sb.append("    public PushResult push(String identifier) {\n");
            sb.append("        return varde.push(").append(specFqn).append(".class, identifier);\n");
            sb.append("    }\n\n");
            sb.append("    public PushResult push(Connection connection, String identifier) {\n");
            sb.append("        return varde.on(connection).push(TaskDraft.of(").append(specFqn).append(".class, identifier));\n");
            sb.append("    }\n\n");
            sb.append("    public TaskDraft<Void> draft(String identifier) {\n");
            sb.append("        return TaskDraft.of(").append(specFqn).append(".class, identifier);\n");
            sb.append("    }\n");
        } else {
            sb.append("    public PushResult push(String identifier, ").append(payloadType).append(" payload) {\n");
            sb.append("        return varde.push(").append(specFqn).append(".class, identifier, payload);\n");
            sb.append("    }\n\n");
            sb.append("    public PushResult push(Connection connection, String identifier, ").append(payloadType).append(" payload) {\n");
            sb.append("        return varde.on(connection).push(TaskDraft.of(").append(specFqn).append(".class, identifier, payload));\n");
            sb.append("    }\n\n");
            sb.append("    public PushResult coalesce(String identifier, ").append(payloadType).append(" payload) {\n");
            sb.append("        return varde.coalesce(").append(specFqn).append(".class, identifier, payload);\n");
            sb.append("    }\n\n");
            sb.append("    public TaskDraft<").append(payloadType).append("> draft(String identifier, ").append(payloadType).append(" payload) {\n");
            sb.append("        return TaskDraft.of(").append(specFqn).append(".class, identifier, payload);\n");
            sb.append("    }\n");
        }
        sb.append("}\n");

        writeSource(fqn, sb.toString(), spec);
    }

    private void generateWorkflowClient(DiscoveredModel.WorkflowEntry wf, TypeElement spec) {
        String pkg = targetPackage(spec);
        String baseName = spec.getSimpleName().toString();
        String clientName = baseName + "Client";
        String runName = baseName + "Run";
        String clientFqn = pkg.isEmpty() ? clientName : pkg + "." + clientName;
        String runFqn = pkg.isEmpty() ? runName : pkg + "." + runName;
        if (!generatedTypes.add(clientFqn)) {
            return;
        }
        generatedTypes.add(runFqn);

        String specFqn = spec.getQualifiedName().toString();
        String inputType = wf.inputType() != null ? wf.inputType().toString() : "java.lang.Void";
        String outputType = wf.outputType() != null ? wf.outputType().toString() : "java.lang.Void";

        // 1. Generate <Spec>Client
        StringBuilder client = new StringBuilder();
        if (!pkg.isEmpty()) {
            client.append("package ").append(pkg).append(";\n\n");
        }
        client.append("import io.github.khopland.varde.workflow.VardeWorkflows;\n");
        client.append("import java.util.Objects;\n");
        client.append("import java.util.Optional;\n");
        client.append("import java.util.UUID;\n");
        client.append("import javax.annotation.processing.Generated;\n\n");
        client.append("@Generated(\"io.github.khopland.varde.compiler.VardeCompilerProcessor\")\n");
        client.append("public final class ").append(clientName).append(" {\n\n");
        client.append("    private final VardeWorkflows workflows;\n\n");
        client.append("    public ").append(clientName).append("(VardeWorkflows workflows) {\n");
        client.append("        this.workflows = Objects.requireNonNull(workflows, \"workflows\");\n");
        client.append("    }\n\n");
        client.append("    public ").append(runName).append(" start(String businessKey, ").append(inputType).append(" input) {\n");
        client.append("        return new ").append(runName).append("(workflows.start(").append(specFqn).append(".class, businessKey, input));\n");
        client.append("    }\n\n");
        client.append("    public Optional<").append(runName).append("> run(UUID runId) {\n");
        client.append("        return workflows.run(").append(specFqn).append(".class, runId).map(").append(runName).append("::new);\n");
        client.append("    }\n\n");
        client.append("    public Optional<").append(runName).append("> run(String businessKey) {\n");
        client.append("        return workflows.run(").append(specFqn).append(".class, businessKey).map(").append(runName).append("::new);\n");
        client.append("    }\n");
        client.append("}\n");

        writeSource(clientFqn, client.toString(), spec);

        // 2. Generate <Spec>Run
        StringBuilder run = new StringBuilder();
        if (!pkg.isEmpty()) {
            run.append("package ").append(pkg).append(";\n\n");
        }
        run.append("import io.github.khopland.varde.workflow.RunHandle;\n");
        run.append("import io.github.khopland.varde.workflow.RunOutcome;\n");
        run.append("import io.github.khopland.varde.workflow.RunStatus;\n");
        run.append("import io.github.khopland.varde.workflow.SignalDelivery;\n");
        run.append("import java.time.Duration;\n");
        run.append("import java.util.Objects;\n");
        run.append("import java.util.Optional;\n");
        run.append("import java.util.UUID;\n");
        run.append("import java.util.concurrent.TimeoutException;\n");
        run.append("import javax.annotation.processing.Generated;\n\n");
        run.append("@Generated(\"io.github.khopland.varde.compiler.VardeCompilerProcessor\")\n");
        run.append("public final class ").append(runName).append(" {\n\n");
        run.append("    private final RunHandle<").append(outputType).append("> handle;\n\n");
        run.append("    public ").append(runName).append("(RunHandle<").append(outputType).append("> handle) {\n");
        run.append("        this.handle = Objects.requireNonNull(handle, \"handle\");\n");
        run.append("    }\n\n");
        run.append("    public RunHandle<").append(outputType).append("> handle() {\n");
        run.append("        return handle;\n");
        run.append("    }\n\n");
        run.append("    public UUID id() {\n");
        run.append("        return handle.id();\n");
        run.append("    }\n\n");
        run.append("    public String businessKey() {\n");
        run.append("        return handle.businessKey();\n");
        run.append("    }\n\n");
        run.append("    public RunStatus status() {\n");
        run.append("        return handle.status();\n");
        run.append("    }\n\n");
        run.append("    public Optional<RunOutcome<").append(outputType).append(">> outcome() {\n");
        run.append("        return handle.outcome();\n");
        run.append("    }\n\n");
        run.append("    public ").append(outputType).append(" await(Duration timeout) throws TimeoutException, InterruptedException {\n");
        run.append("        return handle.await(timeout);\n");
        run.append("    }\n\n");
        run.append("    public boolean cancel() {\n");
        run.append("        return handle.cancel();\n");
        run.append("    }\n\n");
        run.append("    public boolean cancel(String reason) {\n");
        run.append("        return handle.cancel(reason);\n");
        run.append("    }\n");

        // Typed signal methods
        Set<String> emittedSignals = new LinkedHashSet<>();
        for (TypeMirror sigType : wf.signals().values()) {
            String sigFqn = VardeTypes.qualifiedName(sigType);
            String sigSimple = simpleNameOf(sigType);
            if (!emittedSignals.add(sigSimple)) {
                continue;
            }
            run.append("\n    public SignalDelivery signal").append(sigSimple).append("(").append(sigFqn).append(" payload) {\n");
            run.append("        return handle.signal(").append(sigFqn).append(".class, payload);\n");
            run.append("    }\n\n");
            run.append("    public SignalDelivery signal").append(sigSimple).append("(").append(sigFqn).append(" payload, String dedupKey) {\n");
            run.append("        return handle.signal(").append(sigFqn).append(".class, payload, dedupKey);\n");
            run.append("    }\n");
        }

        // Typed query methods
        Set<String> emittedStates = new LinkedHashSet<>();
        for (TypeMirror stateType : wf.publishedStates()) {
            String stateFqn = VardeTypes.qualifiedName(stateType);
            String stateSimple = simpleNameOf(stateType);
            if (!emittedStates.add(stateSimple)) {
                continue;
            }
            run.append("\n    public Optional<").append(stateFqn).append("> query").append(stateSimple).append("() {\n");
            run.append("        return handle.query(").append(stateFqn).append(".class);\n");
            run.append("    }\n");
        }

        run.append("}\n");
        writeSource(runFqn, run.toString(), spec);
    }

    private String targetPackage(TypeElement spec) {
        if (packageOverride != null) {
            return packageOverride;
        }
        PackageElement pkg = vardeTypes.elements().getPackageOf(spec);
        return pkg == null || pkg.isUnnamed() ? "" : pkg.getQualifiedName().toString();
    }

    private void writeSource(String fqn, String content, TypeElement originating) {
        try {
            JavaFileObject file = filer.createSourceFile(fqn, originating);
            try (Writer writer = file.openWriter()) {
                writer.write(content);
            }
        } catch (IOException e) {
            diagnostics.note("Failed to generate " + fqn + ": " + e.getMessage());
        }
    }

    private static String simpleNameOf(TypeMirror type) {
        if (type instanceof DeclaredType dt && dt.asElement() instanceof TypeElement te) {
            return te.getSimpleName().toString();
        }
        String raw = type.toString();
        int dot = raw.lastIndexOf('.');
        return dot >= 0 ? raw.substring(dot + 1) : raw;
    }
}
