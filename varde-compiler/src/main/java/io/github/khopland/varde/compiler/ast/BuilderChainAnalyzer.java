package io.github.khopland.varde.compiler.ast;

import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.LambdaExpressionTree;
import com.sun.source.tree.LiteralTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.util.TreePath;
import com.sun.source.util.TreePathScanner;
import com.sun.source.util.Trees;

import io.github.khopland.varde.compiler.Diagnostics;
import io.github.khopland.varde.compiler.VardeRule;
import io.github.khopland.varde.compiler.VardeTypes;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import javax.lang.model.element.Element;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeMirror;

import org.jspecify.annotations.Nullable;

/**
 * Validates fluent {@code Workflow.Builder} and {@code Workflow.BranchBuilder} chains at compile
 * time: duplicate step names, invalid step names, misplaced modifiers ({@code retry}, {@code onError},
 * {@code compensate}, {@code concurrency}, {@code where}, {@code onTimeout}, {@code method}),
 * unknown {@code awaitChild} targets, untyped generic {@code Class} literals, and non-determinism
 * inside builder control lambdas.
 */
public final class BuilderChainAnalyzer {

    private static final Set<String> STEP_KINDS = Set.of(
        "step", "stepBatch", "transact", "transactVoid", "transactBatch"
    );

    private static final Set<String> NAMED_BUILDER_METHODS = Set.of(
        "step", "stepBatch", "transact", "transactVoid", "transactBatch",
        "sleep", "sleepUntil", "await", "awaitAny", "when", "parallel",
        "forEachParallel", "mapParallel", "continueAsNew", "child", "startChild",
        "awaitChild", "sameKey", "push", "patched"
    );

    private static final Set<String> CONTROL_LAMBDA_METHODS = Set.of(
        "when", "forEachParallel", "mapParallel", "sleepUntil", "child", "startChild"
    );

    private final Trees trees;
    private final VardeTypes vardeTypes;
    private final Diagnostics diagnostics;

    public BuilderChainAnalyzer(Trees trees, VardeTypes vardeTypes, Diagnostics diagnostics) {
        this.trees = trees;
        this.vardeTypes = vardeTypes;
        this.diagnostics = diagnostics;
    }

    public void analyzeType(TypeElement type) {
        TreePath typePath = trees.getPath(type);
        if (typePath == null) {
            return;
        }
        Set<MethodInvocationTree> visitedRoots = new HashSet<>();
        new TreePathScanner<@Nullable Void, @Nullable Void>() {
            @Override
            public @Nullable Void visitMethodInvocation(MethodInvocationTree node, @Nullable Void unused) {
                TreePath path = getCurrentPath();
                if (isBuilderCall(path) && isOutermostBuilderCall(path) && visitedRoots.add(node)) {
                    analyzeChain(path);
                }
                return super.visitMethodInvocation(node, null);
            }
        }.scan(typePath, null);
    }

    private boolean isBuilderCall(TreePath path) {
        Element el = trees.getElement(path);
        if (!(el instanceof ExecutableElement exec)) {
            return false;
        }
        if (!(exec.getEnclosingElement() instanceof TypeElement te)) {
            return false;
        }
        return vardeTypes.isSubtype(te, VardeTypes.WORKFLOW_STEP_BUILDER)
            || vardeTypes.isSubtype(te, VardeTypes.WORKFLOW_BUILDER)
            || vardeTypes.isSubtype(te, VardeTypes.WORKFLOW_BRANCH_BUILDER);
    }

    private boolean isOutermostBuilderCall(TreePath path) {
        TreePath parent = path.getParentPath();
        if (parent != null && parent.getLeaf() instanceof MemberSelectTree) {
            TreePath grandParent = parent.getParentPath();
            if (grandParent != null && grandParent.getLeaf() instanceof MethodInvocationTree
                && isBuilderCall(grandParent)) {
                return false;
            }
        }
        return true;
    }

    private record ChainCall(MethodInvocationTree tree, TreePath path, String name) {}

    private void analyzeChain(TreePath outermostPath) {
        List<ChainCall> chain = new ArrayList<>();
        TreePath current = outermostPath;
        while (current != null && current.getLeaf() instanceof MethodInvocationTree inv && isBuilderCall(current)) {
            Element el = trees.getElement(current);
            if (!(el instanceof ExecutableElement exec)) {
                break;
            }
            chain.add(new ChainCall(inv, current, exec.getSimpleName().toString()));
            if (inv.getMethodSelect() instanceof MemberSelectTree ms) {
                current = new TreePath(new TreePath(current, ms), ms.getExpression());
            } else {
                break;
            }
        }
        Collections.reverse(chain);

        Set<String> seenNames = new HashSet<>();
        Set<String> startedChildren = new HashSet<>();
        @Nullable String lastNodeKind = null;
        @Nullable TypeMirror lastAwaitSignalType = null;
        int stepCount = 0;

        for (ChainCall call : chain) {
            String name = call.name();
            List<? extends ExpressionTree> args = call.tree().getArguments();

            // 1. Check literal step name validity & duplicates
            if (NAMED_BUILDER_METHODS.contains(name) && !args.isEmpty()) {
                String literalName = extractStringLiteral(args.getFirst());
                if (literalName != null) {
                    if (!VardeTypes.isValidStepName(literalName)) {
                        diagnostics.report(
                            VardeRule.INVALID_NAME,
                            new TreePath(call.path(), args.getFirst()),
                            "Invalid workflow step name \"" + literalName + "\": must be non-blank and must not contain '/', '[', ']', '#', or newlines.",
                            "Choose a simple step name such as \"charge\"."
                        );
                    } else if (!seenNames.add(literalName)) {
                        diagnostics.report(
                            VardeRule.BUILDER_INVALID,
                            new TreePath(call.path(), args.getFirst()),
                            "Duplicate workflow step name \"" + literalName + "\" in the same builder scope.",
                            "Give each step in the same scope a unique name."
                        );
                    }
                    if (name.equals("startChild")) {
                        startedChildren.add(literalName);
                    }
                }
            }

            // 2. Check awaitChild target
            if (name.equals("awaitChild") && args.size() >= 2) {
                String targetChild = extractStringLiteral(args.get(1));
                if (targetChild != null && !startedChildren.contains(targetChild)) {
                    diagnostics.report(
                        VardeRule.BUILDER_INVALID,
                        new TreePath(call.path(), args.get(1)),
                        "awaitChild references '" + targetChild + "', but no startChild(\"" + targetChild + "\", ...) precedes it in this builder chain.",
                        "Declare .startChild(\"" + targetChild + "\", ...) before .awaitChild(...)."
                    );
                }
            }

            // 3. Check untyped generic Class literal in step / stepBatch
            if ((name.equals("step") || name.equals("stepBatch")) && args.size() >= 2) {
                TypeMirror classArg = trees.getTypeMirror(new TreePath(call.path(), args.get(1)));
                TypeMirror unwrapped = unwrapClassLiteralType(classArg);
                if (unwrapped instanceof DeclaredType dt && dt.asElement() instanceof TypeElement te
                    && !te.getTypeParameters().isEmpty()) {
                    diagnostics.report(
                        VardeRule.UNTYPED_GENERIC_STEP,
                        new TreePath(call.path(), args.get(1)),
                        "Builder ." + name + "(..., " + te.getSimpleName() + ".class, ...) erases generic type arguments.",
                        "Use Workflow.Key.of(\"name\", new TypeRef<" + te.getSimpleName() + "<...>>() {}) instead."
                    );
                }
            }

            // 4. Check modifier placement
            switch (name) {
                case "retry", "onError" -> {
                    if (lastNodeKind == null || !STEP_KINDS.contains(lastNodeKind)) {
                        diagnostics.report(
                            VardeRule.BUILDER_INVALID,
                            call.path(),
                            "." + name + "(...) does not apply after " + describeLast(lastNodeKind) + ".",
                            "Place ." + name + "(...) immediately after a step, stepBatch, or transact call."
                        );
                    }
                }
                case "compensate" -> {
                    if (lastNodeKind == null || (!STEP_KINDS.contains(lastNodeKind) && !lastNodeKind.equals("child") && !lastNodeKind.equals("startChild"))) {
                        diagnostics.report(
                            VardeRule.BUILDER_INVALID,
                            call.path(),
                            ".compensate(...) does not apply after " + describeLast(lastNodeKind) + ".",
                            "Place .compensate(...) immediately after a step, transact, child, or startChild call."
                        );
                    }
                }
                case "concurrency" -> {
                    if (!"forEachParallel".equals(lastNodeKind) && !"mapParallel".equals(lastNodeKind)) {
                        diagnostics.report(
                            VardeRule.BUILDER_INVALID,
                            call.path(),
                            ".concurrency(...) only applies after .forEachParallel(...) or .mapParallel(...).",
                            "Move .concurrency(...) directly after .forEachParallel(...) or .mapParallel(...)."
                        );
                    }
                }
                case "onTimeout" -> {
                    if (!"await".equals(lastNodeKind) && !"awaitAny".equals(lastNodeKind)) {
                        diagnostics.report(
                            VardeRule.BUILDER_INVALID,
                            call.path(),
                            ".onTimeout(...) only applies after .await(...) or .awaitAny(...).",
                            "Move .onTimeout(...) directly after .await(...) or .awaitAny(...)."
                        );
                    }
                }
                case "where" -> {
                    if (!"await".equals(lastNodeKind)) {
                        diagnostics.report(
                            VardeRule.BUILDER_INVALID,
                            call.path(),
                            ".where(...) only applies after .await(...).",
                            "Move .where(...) directly after .await(...)."
                        );
                    } else if (lastAwaitSignalType != null && !args.isEmpty()) {
                        TypeMirror whereType = unwrapClassLiteralType(trees.getTypeMirror(new TreePath(call.path(), args.getFirst())));
                        if (whereType != null && !vardeTypes.types().isSameType(vardeTypes.types().erasure(whereType), vardeTypes.types().erasure(lastAwaitSignalType))) {
                            diagnostics.report(
                                VardeRule.BUILDER_INVALID,
                                new TreePath(call.path(), args.getFirst()),
                                ".where(" + VardeTypes.qualifiedName(whereType) + ".class, ...) does not match the preceding .await(...) signal type "
                                    + VardeTypes.qualifiedName(lastAwaitSignalType) + ".",
                                "Use " + VardeTypes.qualifiedName(lastAwaitSignalType) + ".class in .where(...)."
                            );
                        }
                    }
                }
                case "method" -> {
                    if (stepCount > 0) {
                        diagnostics.report(
                            VardeRule.BUILDER_INVALID,
                            call.path(),
                            ".method(...) cannot be combined with builder steps added earlier in the chain.",
                            "Either build steps with the builder or use .method(...) on a fresh Workflow.Builder."
                        );
                    }
                }
                case "timeout", "returns", "build", "apply" -> {
                    // Modifiers / terminal calls that do not replace lastNodeKind
                }
                default -> {
                    lastNodeKind = name;
                    stepCount++;
                    if (name.equals("await") && args.size() >= 2) {
                        lastAwaitSignalType = unwrapClassLiteralType(trees.getTypeMirror(new TreePath(call.path(), args.get(1))));
                    } else {
                        lastAwaitSignalType = null;
                    }
                }
            }

            // 5. Check non-determinism in builder control lambdas
            if (CONTROL_LAMBDA_METHODS.contains(name)) {
                checkControlLambdasForDeterminism(call, name);
            }
        }
    }

    private void checkControlLambdasForDeterminism(ChainCall call, String methodName) {
        List<? extends ExpressionTree> args = call.tree().getArguments();
        // Control lambda index:
        // when(name, predicate, branch) -> idx 1
        // forEachParallel(name, items, ..., body) -> idx 1
        // mapParallel(name, items, ..., mapper) -> idx 1
        // sleepUntil(name, instantFn) -> idx 1
        // child(name, spec, [opts,] inputFn) / startChild(...) -> last arg
        int idx = (methodName.equals("child") || methodName.equals("startChild")) ? args.size() - 1 : 1;
        if (idx < 0 || idx >= args.size()) {
            return;
        }
        ExpressionTree arg = args.get(idx);
        if (!(arg instanceof LambdaExpressionTree)) {
            return;
        }
        new TreePathScanner<@Nullable Void, @Nullable Void>() {
            @Override
            public @Nullable Void visitMethodInvocation(MethodInvocationTree node, @Nullable Void unused) {
                DeterminismRules.Violation v = DeterminismRules.checkMethodInvocation(trees, getCurrentPath());
                if (v != null) {
                    diagnostics.report(VardeRule.NON_DETERMINISM, getCurrentPath(), v.description(), v.fix());
                }
                return super.visitMethodInvocation(node, null);
            }

            @Override
            public @Nullable Void visitNewClass(NewClassTree node, @Nullable Void unused) {
                DeterminismRules.Violation v = DeterminismRules.checkNewClass(trees, getCurrentPath());
                if (v != null) {
                    diagnostics.report(VardeRule.NON_DETERMINISM, getCurrentPath(), v.description(), v.fix());
                }
                return super.visitNewClass(node, null);
            }
        }.scan(new TreePath(call.path(), arg), null);
    }

    private static @Nullable String extractStringLiteral(ExpressionTree expr) {
        if (expr instanceof LiteralTree lit && lit.getValue() instanceof String s) {
            return s;
        }
        return null;
    }

    private static @Nullable TypeMirror unwrapClassLiteralType(@Nullable TypeMirror tm) {
        if (tm instanceof DeclaredType dt
            && dt.asElement() instanceof TypeElement te
            && te.getQualifiedName().contentEquals("java.lang.Class")
            && dt.getTypeArguments().size() == 1) {
            return dt.getTypeArguments().getFirst();
        }
        return null;
    }

    private static String describeLast(@Nullable String lastNodeKind) {
        return lastNodeKind == null ? "an empty builder" : "." + lastNodeKind + "(...)";
    }
}
