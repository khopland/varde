package io.github.khopland.varde.compiler;

import com.sun.source.tree.AnnotationTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.LiteralTree;
import com.sun.source.tree.ModifiersTree;
import com.sun.source.tree.NewArrayTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.VariableTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.ClassTree;
import com.sun.source.util.TreePath;
import com.sun.source.util.Trees;

import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import javax.annotation.processing.Messager;
import javax.annotation.processing.ProcessingEnvironment;
import javax.lang.model.element.Element;
import javax.tools.Diagnostic;

import org.jspecify.annotations.Nullable;

/**
 * Formats and emits compile-time diagnostics while honoring {@code @SuppressWarnings("varde:...")}
 * and {@code -Avarde.severity.<rule>=ERROR|WARN|OFF}.
 */
public final class Diagnostics {

    public static final String SEVERITY_OPTION_PREFIX = "varde.severity.";

    private final Messager messager;
    private final Trees trees;
    private final Map<VardeRule, VardeRule.Severity> severities;

    public Diagnostics(ProcessingEnvironment processingEnv, Trees trees) {
        this.messager = processingEnv.getMessager();
        this.trees = trees;
        this.severities = new EnumMap<>(VardeRule.class);
        for (VardeRule rule : VardeRule.values()) {
            severities.put(rule, rule.defaultSeverity());
        }
        parseSeverityOptions(processingEnv.getOptions());
    }

    private void parseSeverityOptions(Map<String, String> options) {
        for (Map.Entry<String, String> entry : options.entrySet()) {
            String key = entry.getKey();
            if (!key.startsWith(SEVERITY_OPTION_PREFIX)) {
                continue;
            }
            String ruleKey = key.substring(SEVERITY_OPTION_PREFIX.length());
            VardeRule rule = VardeRule.parse(ruleKey);
            if (rule == null) {
                messager.printMessage(
                    Diagnostic.Kind.WARNING,
                    "[varde-compiler] Unknown rule in option -A" + key + "=" + entry.getValue()
                );
                continue;
            }
            String rawSeverity = entry.getValue();
            try {
                VardeRule.Severity severity = VardeRule.Severity.valueOf(rawSeverity.trim().toUpperCase(Locale.ROOT));
                severities.put(rule, severity);
            } catch (IllegalArgumentException e) {
                messager.printMessage(
                    Diagnostic.Kind.WARNING,
                    "[varde-compiler] Invalid severity '" + rawSeverity + "' for -A" + key + " (expected ERROR, WARN, or OFF)"
                );
            }
        }
    }

    public VardeRule.Severity severityOf(VardeRule rule) {
        return severities.getOrDefault(rule, rule.defaultSeverity());
    }

    public void report(VardeRule rule, Element element, String message, @Nullable String fix) {
        VardeRule.Severity severity = severityOf(rule);
        if (severity == VardeRule.Severity.OFF || isSuppressed(rule, element)) {
            return;
        }
        messager.printMessage(toKind(severity), format(rule, message, fix), element);
    }

    public void report(VardeRule rule, TreePath path, String message, @Nullable String fix) {
        VardeRule.Severity severity = severityOf(rule);
        if (severity == VardeRule.Severity.OFF || isSuppressed(rule, path)) {
            return;
        }
        trees.printMessage(toKind(severity), format(rule, message, fix), path.getLeaf(), path.getCompilationUnit());
    }

    public void reportGlobal(VardeRule rule, String message, @Nullable String fix) {
        VardeRule.Severity severity = severityOf(rule);
        if (severity == VardeRule.Severity.OFF) {
            return;
        }
        messager.printMessage(toKind(severity), format(rule, message, fix));
    }

    public void note(String message) {
        messager.printMessage(Diagnostic.Kind.NOTE, "[varde-compiler] " + message);
    }

    private static Diagnostic.Kind toKind(VardeRule.Severity severity) {
        return severity == VardeRule.Severity.ERROR ? Diagnostic.Kind.ERROR : Diagnostic.Kind.WARNING;
    }

    private static String format(VardeRule rule, String message, @Nullable String fix) {
        StringBuilder sb = new StringBuilder();
        sb.append('[').append(rule.code()).append("] ").append(message);
        if (fix != null && !fix.isBlank()) {
            sb.append("\n  Fix: ").append(fix);
        }
        sb.append("\n  Suppress: @SuppressWarnings(\"").append(rule.code()).append("\")");
        return sb.toString();
    }

    public static boolean isSuppressed(VardeRule rule, Element element) {
        for (Element current = element; current != null; current = current.getEnclosingElement()) {
            SuppressWarnings sw = current.getAnnotation(SuppressWarnings.class);
            if (sw != null && matchesSuppression(rule, sw.value())) {
                return true;
            }
        }
        return false;
    }

    public static boolean isSuppressed(VardeRule rule, TreePath path) {
        for (TreePath current = path; current != null; current = current.getParentPath()) {
            Tree leaf = current.getLeaf();
            ModifiersTree modifiers = switch (leaf) {
                case VariableTree v -> v.getModifiers();
                case MethodTree m -> m.getModifiers();
                case ClassTree c -> c.getModifiers();
                default -> null;
            };
            if (modifiers != null && hasSuppressionAnnotation(rule, modifiers.getAnnotations())) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasSuppressionAnnotation(VardeRule rule, List<? extends AnnotationTree> annotations) {
        for (AnnotationTree annotation : annotations) {
            String typeName = annotation.getAnnotationType().toString();
            if (!typeName.equals("SuppressWarnings") && !typeName.endsWith(".SuppressWarnings")) {
                continue;
            }
            for (ExpressionTree arg : annotation.getArguments()) {
                if (matchesSuppressionExpr(rule, arg)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean matchesSuppressionExpr(VardeRule rule, ExpressionTree expr) {
        if (expr instanceof com.sun.source.tree.AssignmentTree assign) {
            return matchesSuppressionExpr(rule, assign.getExpression());
        }
        if (expr instanceof LiteralTree literal && literal.getValue() instanceof String s) {
            return matchesSuppressionToken(rule, s);
        }
        if (expr instanceof NewArrayTree array) {
            for (ExpressionTree init : array.getInitializers()) {
                if (matchesSuppressionExpr(rule, init)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean matchesSuppression(VardeRule rule, String[] tokens) {
        for (String token : tokens) {
            if (matchesSuppressionToken(rule, token)) {
                return true;
            }
        }
        return false;
    }

    private static boolean matchesSuppressionToken(VardeRule rule, String token) {
        String normalized = token.trim().toLowerCase(Locale.ROOT);
        return normalized.equals("all")
            || normalized.equals("varde:all")
            || normalized.equals(rule.code());
    }
}
