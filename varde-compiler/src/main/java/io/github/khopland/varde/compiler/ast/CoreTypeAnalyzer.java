package io.github.khopland.varde.compiler.ast;

import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.ParameterizedTypeTree;
import com.sun.source.tree.Tree;
import com.sun.source.util.TreePath;
import com.sun.source.util.TreePathScanner;
import com.sun.source.util.Trees;

import io.github.khopland.varde.compiler.Diagnostics;
import io.github.khopland.varde.compiler.DiscoveredModel;
import io.github.khopland.varde.compiler.VardeRule;
import io.github.khopland.varde.compiler.VardeTypes;

import java.util.HashSet;
import java.util.Set;

import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.NestingKind;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.type.TypeVariable;

import org.jspecify.annotations.Nullable;

/**
 * Core Varde compile-time checks: raw or type-variable {@code TypeRef} instantiations, and
 * Jackson 3 payload serializability checks on discovered persisted types.
 */
public final class CoreTypeAnalyzer {

    private static final String JSON_CREATOR_JACKSON3 = "com.fasterxml.jackson.annotation.JsonCreator";

    private final Trees trees;
    private final VardeTypes vardeTypes;
    private final Diagnostics diagnostics;

    public CoreTypeAnalyzer(Trees trees, VardeTypes vardeTypes, Diagnostics diagnostics) {
        this.trees = trees;
        this.vardeTypes = vardeTypes;
        this.diagnostics = diagnostics;
    }

    public void analyzeType(TypeElement type) {
        TreePath path = trees.getPath(type);
        if (path == null) {
            return;
        }
        new TreePathScanner<@Nullable Void, @Nullable Void>() {
            @Override
            public @Nullable Void visitNewClass(NewClassTree node, @Nullable Void unused) {
                checkTypeRefInstantiation(node, getCurrentPath());
                return super.visitNewClass(node, null);
            }
        }.scan(path, null);
    }

    private void checkTypeRefInstantiation(NewClassTree node, TreePath path) {
        Element _ = trees.getElement(path); // has javac find the types in this class, which it does not do for getTypeMirror
        Tree id = node.getIdentifier();
        TypeMirror idType = trees.getTypeMirror(new TreePath(path, id));
        if (!vardeTypes.isSubtype(idType, VardeTypes.TYPE_REF)) {
            return;
        }
        if (!(id instanceof ParameterizedTypeTree ptt) || ptt.getTypeArguments().isEmpty()) {
            diagnostics.report(
                VardeRule.RAW_TYPE_REF,
                path,
                "Raw TypeRef instantiation loses all generic type information and throws IllegalArgumentException at runtime.",
                "Specify an explicit type argument: new TypeRef<MyType>() {}."
            );
            return;
        }
        Tree typeArgTree = ptt.getTypeArguments().getFirst();
        TypeMirror argMirror = trees.getTypeMirror(new TreePath(new TreePath(path, id), typeArgTree));
        if (argMirror instanceof TypeVariable tv) {
            diagnostics.report(
                VardeRule.RAW_TYPE_REF,
                new TreePath(path, typeArgTree),
                "TypeRef<" + tv + "> captures an unresolved type variable, which cannot be deserialized by Jackson at runtime.",
                "Pass a concrete TypeRef<ConcreteType> from the caller instead."
            );
        }
    }

    /** Checks all discovered persisted payload/input/output/signal/step-result types for Jackson 3 compatibility. */
    public void validatePersistedTypes(DiscoveredModel model) {
        Set<String> checked = new HashSet<>();
        for (DiscoveredModel.TopicEntry topic : model.topics().values()) {
            if (!topic.keyOnly() && topic.payloadType() != null) {
                checkSerializable(topic.payloadType(), topic.specType(), "topic '" + topic.persistedName() + "' payload", checked);
            }
        }
        for (DiscoveredModel.WorkflowEntry wf : model.workflows().values()) {
            Element anchor = wf.specType();
            if (wf.inputType() != null && anchor != null) {
                checkSerializable(wf.inputType(), anchor, "workflow '" + wf.persistedName() + "' input", checked);
            }
            if (wf.outputType() != null && anchor != null) {
                checkSerializable(wf.outputType(), anchor, "workflow '" + wf.persistedName() + "' output", checked);
            }
            if (anchor != null) {
                for (TypeMirror sig : wf.signals().values()) {
                    checkSerializable(sig, anchor, "workflow '" + wf.persistedName() + "' signal", checked);
                }
                for (TypeMirror stepRes : wf.stepResultTypes()) {
                    checkSerializable(stepRes, anchor, "workflow '" + wf.persistedName() + "' step result", checked);
                }
            }
        }
    }

    private void checkSerializable(TypeMirror type, Element anchor, String role, Set<String> checked) {
        if (type.getKind() != TypeKind.DECLARED) {
            return;
        }
        DeclaredType dt = (DeclaredType) type;
        if (!(dt.asElement() instanceof TypeElement te)) {
            return;
        }
        String fqn = te.getQualifiedName().toString();
        if (!checked.add(fqn + ":" + role)) {
            return;
        }
        // Skip JDK built-ins, Void, records, enums, interfaces, abstract classes
        if (fqn.startsWith("java.") || fqn.startsWith("javax.") || te.getKind() == ElementKind.RECORD
            || te.getKind() == ElementKind.ENUM || te.getKind() == ElementKind.INTERFACE
            || te.getModifiers().contains(Modifier.ABSTRACT)) {
            return;
        }

        // Non-static inner class cannot be instantiated by Jackson
        if (te.getNestingKind() == NestingKind.MEMBER && !te.getModifiers().contains(Modifier.STATIC)) {
            diagnostics.report(
                VardeRule.NON_SERIALIZABLE_PAYLOAD,
                anchor,
                "Persisted " + role + " type " + fqn + " is a non-static inner class, which Jackson cannot deserialize.",
                "Make " + te.getSimpleName() + " a static nested class or a Java record."
            );
            return;
        }

        boolean hasNoArgCtor = false;
        boolean hasJsonCreator = false;
        for (Element enclosed : te.getEnclosedElements()) {
            if (enclosed instanceof ExecutableElement exec) {
                if (exec.getKind() == ElementKind.CONSTRUCTOR && exec.getParameters().isEmpty()) {
                    hasNoArgCtor = true;
                }
                if (vardeTypes.findAnnotation(exec, JSON_CREATOR_JACKSON3) != null) {
                    hasJsonCreator = true;
                }
            }
        }
        if (!hasNoArgCtor && !hasJsonCreator) {
            diagnostics.report(
                VardeRule.NON_SERIALIZABLE_PAYLOAD,
                anchor,
                "Persisted " + role + " type " + fqn + " is not a record and has neither a no-arg constructor nor a @JsonCreator.",
                "Convert " + te.getSimpleName() + " to a Java record, or add a no-arg / @JsonCreator constructor."
            );
        }
    }
}
