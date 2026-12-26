package io.github.khopland.varde.compiler;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import javax.lang.model.element.AnnotationMirror;
import javax.lang.model.element.AnnotationValue;
import javax.lang.model.element.Element;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.PrimitiveType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.Elements;
import javax.lang.model.util.Types;

import org.jspecify.annotations.Nullable;

/** Shared type names and {@link javax.lang.model} helpers matching Varde's runtime rules. */
public final class VardeTypes {

    public static final String TOPIC_SPEC = "io.github.khopland.varde.TopicSpec";
    public static final String KEY_TOPIC_SPEC = "io.github.khopland.varde.KeyTopicSpec";
    public static final String TOPIC_HANDLER = "io.github.khopland.varde.TopicHandler";
    public static final String KEY_TOPIC_HANDLER = "io.github.khopland.varde.KeyTopicHandler";
    public static final String BATCH_TOPIC_HANDLER = "io.github.khopland.varde.BatchTopicHandler";
    public static final String PIPELINE_HANDLER = "io.github.khopland.varde.PipelineHandler";
    public static final String TASK = "io.github.khopland.varde.Task";
    public static final String DECISION = "io.github.khopland.varde.Decision";
    public static final String TYPE_REF = "io.github.khopland.varde.TypeRef";
    public static final String VARDE_NAME = "io.github.khopland.varde.VardeName";
    public static final String VARDE_BUILDER = "io.github.khopland.varde.Varde.Builder";

    public static final String WORKFLOW = "io.github.khopland.varde.workflow.Workflow";
    public static final String WORKFLOW_BUILDER = "io.github.khopland.varde.workflow.Workflow.Builder";
    public static final String WORKFLOW_BRANCH_BUILDER = "io.github.khopland.varde.workflow.Workflow.BranchBuilder";
    public static final String WORKFLOW_STEP_BUILDER = "io.github.khopland.varde.workflow.Workflow.StepBuilder";
    public static final String WORKFLOW_SPEC = "io.github.khopland.varde.workflow.WorkflowSpec";
    public static final String WORKFLOW_HANDLER = "io.github.khopland.varde.workflow.WorkflowHandler";
    public static final String FLOW = "io.github.khopland.varde.workflow.Flow";
    public static final String FLOW_HANDLER = "io.github.khopland.varde.workflow.FlowHandler";
    public static final String WORKFLOW_CONTEXT = "io.github.khopland.varde.workflow.Workflow.Context";

    /** The annotations of the Spring Boot starter and of the Quarkus extension. */
    public static final List<String> VARDE_WORKFLOW = List.of("io.github.khopland.varde.spring.VardeWorkflow", "io.github.khopland.varde.quarkus.VardeWorkflow");
    public static final List<String> VARDE_TASK = List.of("io.github.khopland.varde.spring.VardeTask", "io.github.khopland.varde.quarkus.VardeTask");
    public static final List<String> VARDE_SCHEDULED = List.of("io.github.khopland.varde.spring.VardeScheduled", "io.github.khopland.varde.quarkus.VardeScheduled");
    public static final String SPRING_TRANSACTIONAL = "org.springframework.transaction.annotation.Transactional";
    public static final String JAKARTA_TRANSACTIONAL = "jakarta.transaction.Transactional";

    public static final Set<String> CORE_TOPIC_SPI_BASES = Set.of(
        TOPIC_SPEC,
        KEY_TOPIC_SPEC,
        TOPIC_HANDLER,
        KEY_TOPIC_HANDLER,
        BATCH_TOPIC_HANDLER,
        PIPELINE_HANDLER
    );

    public static final Set<String> CORE_WORKFLOW_SPI_BASES = Set.of(
        WORKFLOW_SPEC,
        WORKFLOW_HANDLER,
        FLOW_HANDLER
    );

    private static final Pattern SAFE_NAME = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$");
    private static final Pattern SUFFIX = Pattern.compile(
        "(?<=.)(?:(?:BatchTopic|Pipeline|KeyTopic|Topic|Workflow|Feed)?Handler|Topic|Workflow|Feed)$");
    private static final Pattern WORD = Pattern.compile("(?<=[\\p{Ll}\\d])(?=\\p{Lu})|(?<=\\p{Lu})(?=\\p{Lu}\\p{Ll})|[_$]+");

    private final Elements elements;
    private final Types types;

    public VardeTypes(Elements elements, Types types) {
        this.elements = elements;
        this.types = types;
    }

    public Elements elements() {
        return elements;
    }

    public Types types() {
        return types;
    }

    public static boolean isValidPersistedName(String name) {
        return !name.isBlank() && SAFE_NAME.matcher(name).matches();
    }

    public static boolean isValidStepName(String name) {
        if (name.isBlank()) {
            return false;
        }
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (c == '/' || c == '[' || c == ']' || c == '#' || c == '\n' || c == '\r') {
                return false;
            }
        }
        return true;
    }

    public static String deriveKebabName(String simpleName) {
        String stripped = SUFFIX.matcher(simpleName).replaceFirst("");
        String[] parts = WORD.split(stripped, -1);
        StringBuilder sb = new StringBuilder();
        for (String part : parts) {
            if (part.isEmpty()) {
                continue;
            }
            if (!sb.isEmpty()) {
                sb.append('-');
            }
            sb.append(part.toLowerCase(Locale.ROOT));
        }
        return sb.toString();
    }

    /** The first annotation found that has one of the names. */
    public @Nullable AnnotationMirror findAnnotation(Element element, List<String> annotationFqns) {
        for (String name : annotationFqns) {
            AnnotationMirror found = findAnnotation(element, name);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    public @Nullable AnnotationMirror findAnnotation(Element element, String annotationFqn) {
        for (AnnotationMirror mirror : element.getAnnotationMirrors()) {
            Element annElement = mirror.getAnnotationType().asElement();
            if (annElement instanceof TypeElement te && te.getQualifiedName().contentEquals(annotationFqn)) {
                return mirror;
            }
        }
        return null;
    }

    public @Nullable AnnotationValue annotationValue(AnnotationMirror mirror, String name) {
        for (Map.Entry<? extends ExecutableElement, ? extends AnnotationValue> entry : mirror.getElementValues().entrySet()) {
            if (entry.getKey().getSimpleName().contentEquals(name)) {
                return entry.getValue();
            }
        }
        return null;
    }

    public @Nullable String annotationStringValue(AnnotationMirror mirror, String name) {
        AnnotationValue value = annotationValue(mirror, name);
        if (value != null && value.getValue() instanceof String s) {
            return s;
        }
        return null;
    }

    public @Nullable String explicitVardeName(TypeElement type) {
        AnnotationMirror mirror = findAnnotation(type, VARDE_NAME);
        return mirror == null ? null : annotationStringValue(mirror, "value");
    }

    public String resolvedPersistedName(TypeElement type) {
        String explicit = explicitVardeName(type);
        if (explicit != null && !explicit.isBlank()) {
            return explicit;
        }
        return deriveKebabName(type.getSimpleName().toString());
    }

    public boolean isSameType(@Nullable TypeMirror type, String fqn) {
        if (type == null || type.getKind() != TypeKind.DECLARED) {
            return false;
        }
        Element element = ((DeclaredType) type).asElement();
        return element instanceof TypeElement te && te.getQualifiedName().contentEquals(fqn);
    }

    public boolean isSubtype(@Nullable TypeMirror type, String fqn) {
        if (type == null || type.getKind() != TypeKind.DECLARED) {
            return false;
        }
        TypeElement target = elements.getTypeElement(fqn);
        if (target == null) {
            return false;
        }
        return types.isSubtype(types.erasure(type), types.erasure(target.asType()));
    }

    public boolean isSubtype(TypeElement type, String fqn) {
        return isSubtype(type.asType(), fqn);
    }

    public TypeMirror boxed(TypeMirror type) {
        if (type.getKind() == TypeKind.VOID) {
            TypeElement voidType = elements.getTypeElement("java.lang.Void");
            return voidType != null ? voidType.asType() : type;
        }
        if (type instanceof PrimitiveType primitive) {
            return types.boxedClass(primitive).asType();
        }
        return type;
    }

    /**
     * Finds the concrete type arguments of {@code targetInterfaceFqn} in the supertype hierarchy of
     * {@code startType}, preserving substitutions across intermediate interfaces and classes.
     */
    public @Nullable List<TypeMirror> findSuperInterfaceTypeArguments(TypeMirror startType, String targetInterfaceFqn) {
        Deque<TypeMirror> queue = new ArrayDeque<>();
        Set<String> visited = new HashSet<>();
        queue.add(startType);
        while (!queue.isEmpty()) {
            TypeMirror current = queue.poll();
            if (!(current instanceof DeclaredType declared)) {
                continue;
            }
            if (!visited.add(current.toString())) {
                continue;
            }
            Element el = declared.asElement();
            if (el instanceof TypeElement te && te.getQualifiedName().contentEquals(targetInterfaceFqn)) {
                return new ArrayList<>(declared.getTypeArguments());
            }
            for (TypeMirror superType : types.directSupertypes(current)) {
                queue.add(superType);
            }
        }
        return null;
    }

    public static String qualifiedName(TypeMirror type) {
        if (type instanceof DeclaredType declared && declared.asElement() instanceof TypeElement te) {
            return te.getQualifiedName().toString();
        }
        return type.toString();
    }
}
