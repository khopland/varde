package io.github.khopland.varde.compiler.ast;

import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.util.TreePath;
import com.sun.source.util.Trees;

import java.util.Set;

import javax.lang.model.element.Element;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeMirror;

import org.jspecify.annotations.Nullable;

/**
 * Identifies provably non-deterministic JDK calls and unordered collection types that break
 * durable workflow replay when used outside {@code flow.step(...)}.
 */
public final class DeterminismRules {

    public record Violation(String description, String fix) {}

    private static final Set<String> TIME_NOW_TYPES = Set.of(
        "java.time.Instant",
        "java.time.LocalDate",
        "java.time.LocalTime",
        "java.time.LocalDateTime",
        "java.time.ZonedDateTime",
        "java.time.OffsetDateTime",
        "java.time.OffsetTime"
    );

    private static final Set<String> RANDOM_TYPES = Set.of(
        "java.util.Random",
        "java.security.SecureRandom",
        "java.util.SplittableRandom",
        "java.util.concurrent.ThreadLocalRandom",
        "java.util.random.RandomGenerator"
    );

    private static final Set<String> UNORDERED_COLLECTION_TYPES = Set.of(
        "java.util.HashMap",
        "java.util.HashSet",
        "java.util.concurrent.ConcurrentHashMap",
        "java.util.IdentityHashMap",
        "java.util.WeakHashMap"
    );

    private DeterminismRules() {}

    public static @Nullable Violation checkMethodInvocation(Trees trees, TreePath invocationPath) {
        Element el = trees.getElement(invocationPath);
        if (!(el instanceof ExecutableElement method)) {
            return null;
        }
        Element enclosing = method.getEnclosingElement();
        if (!(enclosing instanceof TypeElement owner)) {
            return null;
        }
        String ownerFqn = owner.getQualifiedName().toString();
        String name = method.getSimpleName().toString();

        if (TIME_NOW_TYPES.contains(ownerFqn) && name.equals("now") && method.getParameters().isEmpty()) {
            return new Violation(
                owner.getSimpleName() + ".now() reads the wall clock directly, which changes on replay.",
                "Use flow.now() for a replay-safe timestamp, or move the call inside flow.step(...)."
            );
        }
        if (ownerFqn.equals("java.time.Clock") && name.startsWith("system")) {
            return new Violation(
                "Clock." + name + "() reads the system clock directly, which changes on replay.",
                "Use flow.now() for a replay-safe timestamp, or move the call inside flow.step(...)."
            );
        }
        if (ownerFqn.equals("java.lang.System") && (name.equals("currentTimeMillis") || name.equals("nanoTime"))) {
            return new Violation(
                "System." + name + "() returns a different value on every replay.",
                "Use flow.now() for a replay-safe timestamp, or move the call inside flow.step(...)."
            );
        }
        if (ownerFqn.equals("java.util.UUID") && name.equals("randomUUID")) {
            return new Violation(
                "UUID.randomUUID() generates a different UUID on every replay.",
                "Record it in a step: flow.step(\"id\", UUID::randomUUID), or derive it from flow.runId()."
            );
        }
        if (ownerFqn.equals("java.lang.Math") && name.equals("random")) {
            return new Violation(
                "Math.random() generates a different value on every replay.",
                "Move the call inside flow.step(...) so the result is recorded."
            );
        }
        if (RANDOM_TYPES.contains(ownerFqn) && (name.startsWith("next") || name.equals("current") || name.equals("ints")
            || name.equals("longs") || name.equals("doubles"))) {
            return new Violation(
                owner.getSimpleName() + "." + name + "() produces non-deterministic values across replays.",
                "Move random generation inside flow.step(...) so the result is recorded."
            );
        }
        if (ownerFqn.equals("java.lang.Thread") && name.equals("sleep")) {
            return new Violation(
                "Thread.sleep(...) blocks a worker thread and is not durable across restarts.",
                "Use flow.sleep(Duration.of...) for durable waiting."
            );
        }
        return null;
    }

    public static @Nullable Violation checkNewClass(Trees trees, TreePath newClassPath) {
        TypeMirror type = trees.getTypeMirror(newClassPath);
        if (!(type instanceof DeclaredType dt) || !(dt.asElement() instanceof TypeElement te)) {
            return null;
        }
        String fqn = te.getQualifiedName().toString();
        if (fqn.equals("java.util.Random") || fqn.equals("java.security.SecureRandom")) {
            NewClassTree nct = (NewClassTree) newClassPath.getLeaf();
            if (nct.getArguments().isEmpty()) {
                return new Violation(
                    "new " + te.getSimpleName() + "() uses a non-deterministic seed across replays.",
                    "Move random generation inside flow.step(...) so the result is recorded."
                );
            }
        }
        if (fqn.equals("java.util.Date")) {
            NewClassTree nct = (NewClassTree) newClassPath.getLeaf();
            if (nct.getArguments().isEmpty()) {
                return new Violation(
                    "new Date() reads the wall clock directly, which changes on replay.",
                    "Use flow.now() for a replay-safe timestamp."
                );
            }
        }
        return null;
    }

    public static @Nullable String unorderedCollectionReason(Trees trees, TreePath exprPath) {
        TypeMirror type = trees.getTypeMirror(exprPath);
        if (type instanceof DeclaredType dt && dt.asElement() instanceof TypeElement te) {
            String fqn = te.getQualifiedName().toString();
            if (UNORDERED_COLLECTION_TYPES.contains(fqn)) {
                return te.getSimpleName() + " has unspecified iteration order";
            }
        }
        ExpressionTree expr = (ExpressionTree) exprPath.getLeaf();
        if (expr instanceof MethodInvocationTree) {
            Element el = trees.getElement(exprPath);
            if (el instanceof ExecutableElement m && m.getEnclosingElement() instanceof TypeElement owner) {
                String ownerFqn = owner.getQualifiedName().toString();
                String name = m.getSimpleName().toString();
                if ((ownerFqn.equals("java.util.Map") || ownerFqn.equals("java.util.Set"))
                    && (name.equals("of") || name.equals("ofEntries") || name.equals("copyOf"))) {
                    return owner.getSimpleName() + "." + name + "(...) randomizes iteration order per JVM";
                }
                if (ownerFqn.equals("java.util.HashMap") || ownerFqn.equals("java.util.concurrent.ConcurrentHashMap")) {
                    if (name.equals("keySet") || name.equals("values") || name.equals("entrySet")) {
                        return owner.getSimpleName() + "." + name + "() has unspecified iteration order";
                    }
                }
            }
        }
        return null;
    }
}
