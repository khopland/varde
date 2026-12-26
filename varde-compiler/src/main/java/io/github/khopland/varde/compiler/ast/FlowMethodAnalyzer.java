package io.github.khopland.varde.compiler.ast;

import com.sun.source.tree.AssignmentTree;
import com.sun.source.tree.BlockTree;
import com.sun.source.tree.EnhancedForLoopTree;
import com.sun.source.tree.ExpressionStatementTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.IdentifierTree;
import com.sun.source.tree.LambdaExpressionTree;
import com.sun.source.tree.LiteralTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.StatementTree;
import com.sun.source.tree.ThrowTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.VariableTree;
import com.sun.source.util.TreePath;
import com.sun.source.util.TreePathScanner;
import com.sun.source.util.Trees;

import io.github.khopland.varde.compiler.Diagnostics;
import io.github.khopland.varde.compiler.DiscoveredModel;
import io.github.khopland.varde.compiler.VardeRule;
import io.github.khopland.varde.compiler.VardeTypes;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import javax.lang.model.element.AnnotationMirror;
import javax.lang.model.element.AnnotationValue;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;

import org.jspecify.annotations.Nullable;

/**
 * AST analyzer for plain-method workflows ({@code @VardeWorkflow}, {@code FlowHandler#run}, and
 * {@code Workflow.Builder#method} lambdas).
 */
public final class FlowMethodAnalyzer {

    private static final Set<String> FLOW_RECORDING_METHODS = Set.of(
        "step", "stepList", "transact", "transactList", "transactVoid", "compensate", "push", "publish",
        "sleep", "sleepUntil", "await", "awaitAny", "fork", "joinAll", "race", "mapParallel", "forEachParallel",
        "child", "startChild", "patched", "continueAsNew"
    );

    private static final Set<String> COMPENSATABLE_METHODS = Set.of(
        "step", "stepList", "transact", "transactList", "transactVoid", "child", "startChild"
    );

    /** Those whose last argument is the code of a step. */
    private static final Set<String> STEP_METHODS = Set.of(
        "step", "stepList", "transact", "transactList", "transactVoid", "compensate"
    );

    /** Those that take lambdas which get a flow of their own as the first parameter. */
    private static final Set<String> BRANCH_METHODS = Set.of("fork", "race", "mapParallel", "forEachParallel");

    private static final Set<String> NAMED_FLOW_METHODS = Set.of(
        "step", "stepList", "transact", "transactList", "transactVoid", "compensate", "push",
        "sleep", "sleepUntil", "await", "awaitAny", "fork", "race", "mapParallel", "forEachParallel",
        "child", "startChild", "patched"
    );

    private static final Set<String> ASYNC_ESCAPE_METHODS = Set.of(
        "supplyAsync", "runAsync", "thenApplyAsync", "thenAcceptAsync", "thenRunAsync",
        "thenComposeAsync", "execute", "submit", "startVirtualThread", "ofVirtual", "parallelStream"
    );

    private final Trees trees;
    private final VardeTypes vardeTypes;
    private final Diagnostics diagnostics;
    private final DiscoveredModel model;

    public FlowMethodAnalyzer(Trees trees, VardeTypes vardeTypes, Diagnostics diagnostics, DiscoveredModel model) {
        this.trees = trees;
        this.vardeTypes = vardeTypes;
        this.diagnostics = diagnostics;
        this.model = model;
    }

    public void analyzeType(TypeElement type) {
        for (Element enclosed : type.getEnclosedElements()) {
            if (enclosed instanceof ExecutableElement method && enclosed.getKind() == ElementKind.METHOD) {
                analyzeMethodIfWorkflow(type, method);
                scanForBuilderMethodLambdas(method);
            } else if (enclosed instanceof TypeElement nested) {
                analyzeType(nested);
            }
        }
    }

    private void analyzeMethodIfWorkflow(TypeElement owner, ExecutableElement method) {
        AnnotationMirror wfAnn = vardeTypes.findAnnotation(method, VardeTypes.VARDE_WORKFLOW);
        if (wfAnn != null) {
            WorkflowTarget target = resolveVardeWorkflowTarget(method, wfAnn);
            analyzeWorkflowBody(owner, method, target);
            return;
        }
        if (method.getSimpleName().contentEquals("run")
            && method.getParameters().size() == 2
            && vardeTypes.isSameType(method.getParameters().get(1).asType(), VardeTypes.FLOW)
            && vardeTypes.isSubtype(owner, VardeTypes.FLOW_HANDLER)) {
            WorkflowTarget target = resolveFlowHandlerTarget(owner, method);
            analyzeWorkflowBody(owner, method, target);
        }
    }

    private WorkflowTarget resolveVardeWorkflowTarget(ExecutableElement method, AnnotationMirror wfAnn) {
        String value = vardeTypes.annotationStringValue(wfAnn, "value");
        if (value != null && !value.isBlank()) {
            TypeMirror input = findNonFlowParamType(method);
            TypeMirror output = vardeTypes.boxed(method.getReturnType());
            DiscoveredModel.WorkflowEntry entry = model.getOrCreateWorkflow(value, null, input, output);
            return new WorkflowTarget(input, entry);
        }
        AnnotationValue specVal = vardeTypes.annotationValue(wfAnn, "spec");
        if (specVal != null && specVal.getValue() instanceof List<?> list && !list.isEmpty()
            && list.getFirst() instanceof AnnotationValue av && av.getValue() instanceof DeclaredType dt
            && dt.asElement() instanceof TypeElement specEl) {
            List<TypeMirror> args = vardeTypes.findSuperInterfaceTypeArguments(dt, VardeTypes.WORKFLOW_SPEC);
            TypeMirror input = (args != null && !args.isEmpty()) ? args.get(0) : null;
            TypeMirror output = (args != null && args.size() >= 2) ? args.get(1) : null;
            String persistedName = vardeTypes.resolvedPersistedName(specEl);
            DiscoveredModel.WorkflowEntry entry = model.getOrCreateWorkflow(persistedName, specEl, input, output);
            return new WorkflowTarget(input, entry);
        }
        return new WorkflowTarget(findNonFlowParamType(method), null);
    }

    private WorkflowTarget resolveFlowHandlerTarget(TypeElement owner, ExecutableElement method) {
        List<TypeMirror> args = vardeTypes.findSuperInterfaceTypeArguments(owner.asType(), VardeTypes.WORKFLOW_SPEC);
        TypeMirror input = (args != null && !args.isEmpty()) ? args.get(0) : findNonFlowParamType(method);
        TypeMirror output = (args != null && args.size() >= 2) ? args.get(1) : vardeTypes.boxed(method.getReturnType());
        String persistedName = vardeTypes.resolvedPersistedName(owner);
        DiscoveredModel.WorkflowEntry entry = model.getOrCreateWorkflow(persistedName, owner, input, output);
        return new WorkflowTarget(input, entry);
    }

    private @Nullable TypeMirror findNonFlowParamType(ExecutableElement method) {
        for (VariableElement p : method.getParameters()) {
            if (!vardeTypes.isSameType(p.asType(), VardeTypes.FLOW)) {
                return vardeTypes.boxed(p.asType());
            }
        }
        return null;
    }

    private void analyzeWorkflowBody(TypeElement owner, ExecutableElement method, WorkflowTarget target) {
        TreePath methodPath = trees.getPath(method);
        if (methodPath == null || !(methodPath.getLeaf() instanceof MethodTree methodTree) || methodTree.getBody() == null) {
            return;
        }
        @Nullable Element flowParam = null;
        for (VariableElement param : method.getParameters()) {
            if (vardeTypes.isSameType(param.asType(), VardeTypes.FLOW)) {
                flowParam = param;
                break;
            }
        }
        BodyScanner scanner = new BodyScanner(owner, target, new HashSet<>(Set.of(method)));
        if (flowParam != null) {
            scanner.pushFlow(flowParam);
        }
        scanner.scan(new TreePath(methodPath, methodTree.getBody()), null);
    }

    private void scanForBuilderMethodLambdas(ExecutableElement method) {
        TreePath methodPath = trees.getPath(method);
        if (methodPath == null) {
            return;
        }
        new TreePathScanner<@Nullable Void, @Nullable Void>() {
            @Override
            public @Nullable Void visitMethodInvocation(MethodInvocationTree node, @Nullable Void unused) {
                Element el = trees.getElement(getCurrentPath());
                if (el instanceof ExecutableElement exec
                    && exec.getSimpleName().contentEquals("method")
                    && exec.getEnclosingElement() instanceof TypeElement te
                    && vardeTypes.isSubtype(te, VardeTypes.WORKFLOW_BUILDER)
                    && node.getArguments().size() == 1
                    && node.getArguments().getFirst() instanceof LambdaExpressionTree lambda) {
                    TreePath lambdaPath = new TreePath(getCurrentPath(), lambda);
                    @Nullable Element flowParam = null;
                    @Nullable TypeMirror inputType = null;
                    if (lambda.getParameters().size() == 2) {
                        TreePath inputParamPath = new TreePath(lambdaPath, lambda.getParameters().get(0));
                        TreePath flowParamPath = new TreePath(lambdaPath, lambda.getParameters().get(1));
                        inputType = trees.getTypeMirror(inputParamPath);
                        flowParam = trees.getElement(flowParamPath);
                    }
                    Element ownerEl = method.getEnclosingElement();
                    if (ownerEl instanceof TypeElement ownerType) {
                        BodyScanner scanner = new BodyScanner(ownerType, new WorkflowTarget(inputType, null), new HashSet<>());
                        if (flowParam != null) {
                            scanner.pushFlow(flowParam);
                        }
                        scanner.scan(new TreePath(lambdaPath, lambda.getBody()), null);
                    }
                }
                return super.visitMethodInvocation(node, null);
            }
        }.scan(methodPath, null);
    }

    private record WorkflowTarget(@Nullable TypeMirror inputType, DiscoveredModel.@Nullable WorkflowEntry entry) {}

    private final class BodyScanner extends TreePathScanner<@Nullable Void, @Nullable Void> {
        private final TypeElement owner;
        private final WorkflowTarget target;
        private final Set<ExecutableElement> visitedHelpers;
        private final Deque<Element> activeFlows = new ArrayDeque<>();
        private final Set<Element> outerFlowsInFork = new HashSet<>();
        private int stepDepth = 0;

        BodyScanner(TypeElement owner, WorkflowTarget target, Set<ExecutableElement> visitedHelpers) {
            this.owner = owner;
            this.target = target;
            this.visitedHelpers = visitedHelpers;
        }

        void pushFlow(Element flowSymbol) {
            activeFlows.push(flowSymbol);
        }

        @Override
        public @Nullable Void visitBlock(BlockTree node, @Nullable Void unused) {
            List<? extends StatementTree> stmts = node.getStatements();
            @Nullable String previousFlowCall = null;
            for (StatementTree stmt : stmts) {
                TreePath stmtPath = new TreePath(getCurrentPath(), stmt);
                String currentFlowCall = extractTopLevelFlowCallName(stmtPath);
                if ("compensate".equals(currentFlowCall)) {
                    if (previousFlowCall == null || !COMPENSATABLE_METHODS.contains(previousFlowCall)) {
                        String after = previousFlowCall == null ? "the start of a block or non-step statement" : "flow." + previousFlowCall + "(...)";
                        diagnostics.report(
                            VardeRule.MISPLACED_COMPENSATE,
                            stmtPath,
                            "flow.compensate(...) must immediately follow flow.step, flow.transact, flow.transactVoid, flow.child, or flow.startChild (found after " + after + ").",
                            "Place flow.compensate(...) directly after the step or child it undoes."
                        );
                    }
                }
                if (currentFlowCall != null) {
                    previousFlowCall = currentFlowCall;
                } else if (!isPureLocalDeclarationWithoutFlow(stmt)) {
                    previousFlowCall = null;
                }
            }
            return super.visitBlock(node, null);
        }

        @Override
        public @Nullable Void visitEnhancedForLoop(EnhancedForLoopTree node, @Nullable Void unused) {
            if (stepDepth == 0) {
                TreePath exprPath = new TreePath(getCurrentPath(), node.getExpression());
                String reason = DeterminismRules.unorderedCollectionReason(trees, exprPath);
                if (reason != null && containsFlowCall(new TreePath(getCurrentPath(), node.getStatement()))) {
                    diagnostics.report(
                        VardeRule.NON_DETERMINISM,
                        getCurrentPath(),
                        "Iterating over an unordered collection (" + reason + ") while calling Flow methods causes non-deterministic step ordering on replay.",
                        "Use LinkedHashMap / LinkedHashSet / TreeMap / List, or sort the elements before iterating."
                    );
                }
            }
            return super.visitEnhancedForLoop(node, null);
        }

        @Override
        public @Nullable Void visitAssignment(AssignmentTree node, @Nullable Void unused) {
            TreePath lhsPath = new TreePath(getCurrentPath(), node.getVariable());
            TreePath rhsPath = new TreePath(getCurrentPath(), node.getExpression());
            Element lhsEl = trees.getElement(lhsPath);
            TypeMirror rhsType = trees.getTypeMirror(rhsPath);
            if (lhsEl != null && lhsEl.getKind() == ElementKind.FIELD && vardeTypes.isSameType(rhsType, VardeTypes.FLOW)) {
                diagnostics.report(
                    VardeRule.FLOW_ESCAPE,
                    getCurrentPath(),
                    "Storing Flow in field '" + lhsEl.getSimpleName() + "' lets it escape its workflow invocation thread.",
                    "Pass Flow as a method parameter instead of storing it in a field."
                );
            }
            return super.visitAssignment(node, null);
        }

        @Override
        public @Nullable Void visitNewClass(NewClassTree node, @Nullable Void unused) {
            if (stepDepth == 0) {
                DeterminismRules.Violation violation = DeterminismRules.checkNewClass(trees, getCurrentPath());
                if (violation != null) {
                    diagnostics.report(VardeRule.NON_DETERMINISM, getCurrentPath(), violation.description(), violation.fix());
                }
            }
            TypeMirror created = trees.getTypeMirror(getCurrentPath());
            if (vardeTypes.isSameType(created, "java.lang.Thread") && capturesFlow(getCurrentPath())) {
                diagnostics.report(
                    VardeRule.FLOW_ESCAPE,
                    getCurrentPath(),
                    "Flow cannot be used inside another Thread; a Flow belongs only to its workflow thread.",
                    "Use flow.fork(name, branch -> ...) for concurrent workflow branches."
                );
            }
            return super.visitNewClass(node, null);
        }

        @Override
        public @Nullable Void visitIdentifier(IdentifierTree node, @Nullable Void unused) {
            Element el = trees.getElement(getCurrentPath());
            if (el != null && outerFlowsInFork.contains(el)) {
                diagnostics.report(
                    VardeRule.FLOW_ESCAPE,
                    getCurrentPath(),
                    "Outer Flow '" + node.getName() + "' used inside a branch. Using the parent Flow inside a branch fails at runtime with CheckpointException.",
                    "Use the Flow parameter passed to the lambda of the branch instead."
                );
            }
            return super.visitIdentifier(node, null);
        }

        @Override
        public @Nullable Void visitMethodInvocation(MethodInvocationTree node, @Nullable Void unused) {
            TreePath path = getCurrentPath();
            Element el = trees.getElement(path);
            if (!(el instanceof ExecutableElement exec)) {
                return super.visitMethodInvocation(node, null);
            }
            Element enclosing = exec.getEnclosingElement();
            String methodName = exec.getSimpleName().toString();

            // 1. Check calls directly on Flow
            if (enclosing instanceof TypeElement ownerType && ownerType.getQualifiedName().contentEquals(VardeTypes.FLOW)) {
                return handleFlowInvocation(node, path, exec, methodName);
            }

            // 2. Check .forEach(...) on unordered collections when body uses Flow
            if (stepDepth == 0 && methodName.equals("forEach") && node.getMethodSelect() instanceof MemberSelectTree ms) {
                TreePath recvPath = new TreePath(new TreePath(path, ms), ms.getExpression());
                String reason = DeterminismRules.unorderedCollectionReason(trees, recvPath);
                if (reason != null && !node.getArguments().isEmpty()
                    && containsFlowCall(new TreePath(path, node.getArguments().getFirst()))) {
                    diagnostics.report(
                        VardeRule.NON_DETERMINISM,
                        path,
                        "forEach() on an unordered collection (" + reason + ") while calling Flow methods causes non-deterministic step ordering on replay.",
                        "Sort the entries or use LinkedHashMap / LinkedHashSet / List before calling Flow."
                    );
                }
            }

            // 3. Check async / thread escape capturing Flow
            if (ASYNC_ESCAPE_METHODS.contains(methodName) && capturesFlow(path)) {
                diagnostics.report(
                    VardeRule.FLOW_ESCAPE,
                    path,
                    "Flow captured in asynchronous call '" + methodName + "(...)'. A Flow works only on its workflow thread.",
                    "Use flow.fork(name, branch -> ...) for parallel branches."
                );
            }

            // 4. Check non-deterministic JDK calls outside step lambdas
            if (stepDepth == 0) {
                DeterminismRules.Violation violation = DeterminismRules.checkMethodInvocation(trees, path);
                if (violation != null) {
                    diagnostics.report(VardeRule.NON_DETERMINISM, path, violation.description(), violation.fix());
                }
            }

            // 5. Follow private / package-private same-class helper methods (with cycle detection)
            if (stepDepth == 0
                && enclosing instanceof TypeElement callOwner
                && callOwner.equals(owner)
                && !exec.getModifiers().contains(Modifier.PUBLIC)
                && visitedHelpers.add(exec)) {
                TreePath helperPath = trees.getPath(exec);
                if (helperPath != null && helperPath.getLeaf() instanceof MethodTree helperTree && helperTree.getBody() != null) {
                    BodyScanner helperScanner = new BodyScanner(owner, target, visitedHelpers);
                    for (VariableElement p : exec.getParameters()) {
                        if (vardeTypes.isSameType(p.asType(), VardeTypes.FLOW)) {
                            helperScanner.pushFlow(p);
                        }
                    }
                    helperScanner.scan(new TreePath(helperPath, helperTree.getBody()), null);
                }
            }

            return super.visitMethodInvocation(node, null);
        }

        private @Nullable Void handleFlowInvocation(
            MethodInvocationTree node,
            TreePath path,
            ExecutableElement exec,
            String methodName
        ) {
            // Scan receiver first (catches outer Flow used in fork!)
            scan(node.getMethodSelect(), null);

            if (stepDepth > 0 && FLOW_RECORDING_METHODS.contains(methodName)) {
                diagnostics.report(
                    VardeRule.FLOW_IN_STEP,
                    path,
                    "Flow." + methodName + "(...) cannot be called inside a step/transact/compensate lambda (throws CheckpointException at runtime).",
                    "Move flow." + methodName + "(...) outside the step lambda. Only flow.idempotencyKey() and metadata getters are allowed inside a step."
                );
            }
            if (stepDepth == 0 && methodName.equals("idempotencyKey")) {
                diagnostics.report(
                    VardeRule.IDEMPOTENCY_KEY_OUTSIDE_STEP,
                    path,
                    "flow.idempotencyKey() is only available inside a flow.step/transact/compensate lambda (throws IllegalStateException at runtime).",
                    "Call flow.idempotencyKey() inside the step lambda."
                );
            }

            // Validate literal step/changeId name
            if (NAMED_FLOW_METHODS.contains(methodName) && !node.getArguments().isEmpty()) {
                ExpressionTree firstArg = node.getArguments().getFirst();
                if (firstArg instanceof LiteralTree lit && lit.getValue() instanceof String nameLit) {
                    if (!VardeTypes.isValidStepName(nameLit)) {
                        diagnostics.report(
                            VardeRule.INVALID_NAME,
                            new TreePath(path, firstArg),
                            "Invalid Flow step/change name \"" + nameLit + "\": must be non-blank and must not contain '/', '[', ']', '#', or newlines.",
                            "Choose a simple name such as \"charge\" or \"load-customer\"."
                        );
                    }
                }
            }

            // Untyped generic return check on step / transact without TypeRef
            if ((methodName.equals("step") || methodName.equals("transact")) && !hasTypeRefParameter(exec)) {
                TypeMirror returnType = trees.getTypeMirror(path);
                if (returnType instanceof DeclaredType dt && !dt.getTypeArguments().isEmpty()) {
                    diagnostics.report(
                        VardeRule.UNTYPED_GENERIC_STEP,
                        path,
                        "flow." + methodName + "(...) returns parameterized type " + returnType + " without a TypeRef. "
                            + "At runtime Strand rejects generic returns with CheckpointException because type arguments are erased.",
                        (isList(dt) ? "Use flow." + methodName + "List(\"name\", " + elementOf(dt) + ".class, ...), or pass" : "Pass") + " an explicit TypeRef: flow." + methodName + "(\"name\", new TypeRef<" + returnType + ">() {}, ...)"
                    );
                }
            }

            // Record step result type, signal type, published state into DiscoveredModel
            recordWorkflowMetadata(node, path, methodName);

            // Check continueAsNew
            if (methodName.equals("continueAsNew")) {
                checkContinueAsNew(node, path);
            }

            // Handle step/transact/transactVoid/compensate lambda bodies (insideStep = true)
            if (STEP_METHODS.contains(methodName)) {
                List<? extends ExpressionTree> args = node.getArguments();
                int lastIdx = args.size() - 1;
                for (int i = 0; i < args.size(); i++) {
                    if (i == lastIdx) {
                        stepDepth++;
                        try {
                            scan(args.get(i), null);
                        } finally {
                            stepDepth--;
                        }
                    } else {
                        scan(args.get(i), null);
                    }
                }
                return null;
            }

            if (BRANCH_METHODS.contains(methodName)) {
                checkItems(node, path, methodName);
                for (ExpressionTree arg : node.getArguments()) {
                    scanBranches(new TreePath(path, arg));
                }
                return null;
            }

            // Scan remaining arguments normally
            for (ExpressionTree arg : node.getArguments()) {
                scan(arg, null);
            }
            return null;
        }

        /** Scans an argument in which lambdas with a Flow as their first parameter run on that and not on the outer one. */
        private void scanBranches(TreePath arg) {
            if (arg.getLeaf() instanceof LambdaExpressionTree lambda) {
                Element branchFlow = lambda.getParameters().isEmpty() ? null
                    : trees.getElement(new TreePath(arg, lambda.getParameters().getFirst()));
                Set<Element> savedOuter = new HashSet<>(outerFlowsInFork);
                outerFlowsInFork.addAll(activeFlows);
                if (branchFlow != null) {
                    activeFlows.push(branchFlow);
                }
                try {
                    scan(arg, null);
                } finally {
                    if (branchFlow != null) {
                        activeFlows.pop();
                    }
                    outerFlowsInFork.clear();
                    outerFlowsInFork.addAll(savedOuter);
                }
            } else if (arg.getLeaf() instanceof MethodInvocationTree call
                && trees.getElement(arg) instanceof ExecutableElement exec && exec.getSimpleName().contentEquals("of")) { // List.of(...)
                for (ExpressionTree element : call.getArguments()) {
                    scanBranches(new TreePath(arg, element));
                }
            } else {
                scan(arg, null);
            }
        }

        /** Items must come in the same order each time the method runs. */
        private void checkItems(MethodInvocationTree node, TreePath path, String methodName) {
            if (stepDepth > 0 || !methodName.endsWith("Parallel") || node.getArguments().size() < 2) {
                return;
            }
            TreePath items = new TreePath(path, node.getArguments().get(1));
            String reason = DeterminismRules.unorderedCollectionReason(trees, items);
            if (reason != null) {
                diagnostics.report(
                    VardeRule.NON_DETERMINISM,
                    path,
                    "flow." + methodName + "(...) over an unordered collection (" + reason + ") gives the items other places on replay.",
                    "Use a List, LinkedHashSet or TreeSet, or sort the items first."
                );
            }
        }

        private void recordWorkflowMetadata(MethodInvocationTree node, TreePath path, String methodName) {
            if (target.entry() == null) {
                return;
            }
            if (STEP_METHODS.contains(methodName)) {
                TypeMirror ret = trees.getTypeMirror(path);
                if (ret != null && ret.getKind() != TypeKind.VOID && !vardeTypes.isSameType(ret, "java.lang.Void")) {
                    target.entry().addStepResultType(ret);
                }
            } else if (methodName.equals("await") && node.getArguments().size() >= 2) {
                ExpressionTree sigArg = node.getArguments().get(1);
                TypeMirror sigClassType = trees.getTypeMirror(new TreePath(path, sigArg));
                TypeMirror signalType = unwrapClassTypeArgument(sigClassType);
                if (signalType != null) {
                    String signalName = VardeTypes.deriveKebabName(simpleNameOf(signalType));
                    if (signalType instanceof DeclaredType dt && dt.asElement() instanceof TypeElement te) {
                        signalName = vardeTypes.resolvedPersistedName(te);
                    }
                    target.entry().addSignal(signalName, signalType);
                }
            } else if (methodName.equals("publish") && node.getArguments().size() == 1) {
                TypeMirror stateType = trees.getTypeMirror(new TreePath(path, node.getArguments().getFirst()));
                if (stateType != null && stateType.getKind() == TypeKind.DECLARED) {
                    target.entry().addPublishedState(stateType);
                }
            }
        }

        private void checkContinueAsNew(MethodInvocationTree node, TreePath path) {
            TreePath parent = path.getParentPath();
            if (parent == null || !(parent.getLeaf() instanceof ThrowTree)) {
                diagnostics.report(
                    VardeRule.CONTINUE_AS_NEW,
                    path,
                    "flow.continueAsNew(...) should be written as 'throw flow.continueAsNew(...)' so control flow terminates cleanly.",
                    "Write: throw flow.continueAsNew(nextInput);"
                );
            }
            if (target.inputType() != null && node.getArguments().size() == 1) {
                ExpressionTree arg = node.getArguments().getFirst();
                TypeMirror argType = trees.getTypeMirror(new TreePath(path, arg));
                if (argType != null && argType.getKind() != TypeKind.NULL) {
                    TypeMirror boxedArg = vardeTypes.boxed(argType);
                    if (!vardeTypes.types().isAssignable(boxedArg, target.inputType())) {
                        diagnostics.report(
                            VardeRule.CONTINUE_AS_NEW,
                            new TreePath(path, arg),
                            "flow.continueAsNew(...) passed " + boxedArg + ", which is not assignable to workflow input type " + target.inputType() + ".",
                            "Pass a value of type " + target.inputType() + "."
                        );
                    }
                }
            }
        }

        /** Whether the type is a list of a class, for which {@code stepList} is the shorter way. */
        private boolean isList(DeclaredType type) {
            return type.asElement() instanceof TypeElement te && te.getQualifiedName().contentEquals("java.util.List")
                && type.getTypeArguments().getFirst() instanceof DeclaredType element && element.getTypeArguments().isEmpty();
        }

        private String elementOf(DeclaredType list) {
            return simpleNameOf(list.getTypeArguments().getFirst());
        }

        private boolean hasTypeRefParameter(ExecutableElement exec) {
            for (VariableElement p : exec.getParameters()) {
                if (vardeTypes.isSubtype(p.asType(), VardeTypes.TYPE_REF)) {
                    return true;
                }
            }
            return false;
        }

        private @Nullable String extractTopLevelFlowCallName(TreePath stmtPath) {
            Tree stmt = stmtPath.getLeaf();
            ExpressionTree expr = null;
            if (stmt instanceof ExpressionStatementTree est) {
                expr = est.getExpression();
            } else if (stmt instanceof VariableTree vt) {
                expr = vt.getInitializer();
            }
            if (expr instanceof MethodInvocationTree inv) {
                TreePath invPath = new TreePath(stmtPath, inv);
                Element el = trees.getElement(invPath);
                if (el instanceof ExecutableElement exec
                    && exec.getEnclosingElement() instanceof TypeElement te
                    && te.getQualifiedName().contentEquals(VardeTypes.FLOW)) {
                    return exec.getSimpleName().toString();
                }
            }
            return null;
        }

        private boolean isPureLocalDeclarationWithoutFlow(StatementTree stmt) {
            return stmt instanceof VariableTree vt && vt.getInitializer() == null;
        }

        private boolean containsFlowCall(TreePath root) {
            final boolean[] found = { false };
            new TreePathScanner<@Nullable Void, @Nullable Void>() {
                @Override
                public @Nullable Void visitMethodInvocation(MethodInvocationTree node, @Nullable Void unused) {
                    if (found[0]) {
                        return null;
                    }
                    Element el = trees.getElement(getCurrentPath());
                    if (el instanceof ExecutableElement exec
                        && exec.getEnclosingElement() instanceof TypeElement te
                        && te.getQualifiedName().contentEquals(VardeTypes.FLOW)) {
                        found[0] = true;
                        return null;
                    }
                    return super.visitMethodInvocation(node, null);
                }
            }.scan(root, null);
            return found[0];
        }

        private boolean capturesFlow(TreePath root) {
            final boolean[] found = { false };
            new TreePathScanner<@Nullable Void, @Nullable Void>() {
                @Override
                public @Nullable Void visitIdentifier(IdentifierTree node, @Nullable Void unused) {
                    if (found[0]) {
                        return null;
                    }
                    TypeMirror tm = trees.getTypeMirror(getCurrentPath());
                    if (vardeTypes.isSameType(tm, VardeTypes.FLOW)) {
                        found[0] = true;
                        return null;
                    }
                    return super.visitIdentifier(node, null);
                }
            }.scan(root, null);
            return found[0];
        }
    }

    private static @Nullable TypeMirror unwrapClassTypeArgument(@Nullable TypeMirror classType) {
        if (classType instanceof DeclaredType dt
            && dt.asElement() instanceof TypeElement te
            && te.getQualifiedName().contentEquals("java.lang.Class")
            && dt.getTypeArguments().size() == 1) {
            return dt.getTypeArguments().getFirst();
        }
        return null;
    }

    private static String simpleNameOf(TypeMirror type) {
        if (type instanceof DeclaredType dt && dt.asElement() instanceof TypeElement te) {
            return te.getSimpleName().toString();
        }
        return type.toString();
    }
}
