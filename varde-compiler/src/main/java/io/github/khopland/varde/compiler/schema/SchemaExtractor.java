package io.github.khopland.varde.compiler.schema;

import io.github.khopland.varde.compiler.DiscoveredModel;
import io.github.khopland.varde.compiler.VardeTypes;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import javax.lang.model.element.AnnotationMirror;
import javax.lang.model.element.AnnotationValue;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.RecordComponentElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.ArrayType;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.type.WildcardType;

import org.jspecify.annotations.Nullable;

/**
 * Walks discovered Varde topics, workflows, signals, and step results to build a canonical
 * {@link SchemaSnapshot} of all reachable user payload types.
 */
public final class SchemaExtractor {

    private static final String JSON_PROPERTY = "com.fasterxml.jackson.annotation.JsonProperty";
    private static final String JSON_ALIAS = "com.fasterxml.jackson.annotation.JsonAlias";
    private static final String JSON_IGNORE = "com.fasterxml.jackson.annotation.JsonIgnore";

    private final VardeTypes vardeTypes;

    public SchemaExtractor(VardeTypes vardeTypes) {
        this.vardeTypes = vardeTypes;
    }

    public SchemaSnapshot extract(DiscoveredModel model) {
        Map<String, SchemaSnapshot.TopicSchema> topics = new TreeMap<>();
        Map<String, SchemaSnapshot.WorkflowSchema> workflows = new TreeMap<>();
        Map<String, SchemaSnapshot.TypeSchema> types = new TreeMap<>();

        for (DiscoveredModel.TopicEntry entry : model.topics().values()) {
            String payloadName = null;
            if (!entry.keyOnly() && entry.payloadType() != null) {
                payloadName = canonicalTypeName(entry.payloadType());
                collectReachable(entry.payloadType(), types);
            }
            topics.put(entry.persistedName(), new SchemaSnapshot.TopicSchema(payloadName));
        }

        for (DiscoveredModel.WorkflowEntry wf : model.workflows().values()) {
            String inputName = null;
            if (wf.inputType() != null && !vardeTypes.isSameType(wf.inputType(), "java.lang.Void")) {
                inputName = canonicalTypeName(wf.inputType());
                collectReachable(wf.inputType(), types);
            }
            String outputName = null;
            if (wf.outputType() != null && !vardeTypes.isSameType(wf.outputType(), "java.lang.Void")) {
                outputName = canonicalTypeName(wf.outputType());
                collectReachable(wf.outputType(), types);
            }
            Map<String, String> signals = new TreeMap<>();
            for (Map.Entry<String, TypeMirror> sig : wf.signals().entrySet()) {
                signals.put(sig.getKey(), canonicalTypeName(sig.getValue()));
                collectReachable(sig.getValue(), types);
            }
            Set<String> stepResults = new TreeSet<>();
            for (TypeMirror stepType : wf.stepResultTypes()) {
                stepResults.add(canonicalTypeName(stepType));
                collectReachable(stepType, types);
            }
            workflows.put(
                wf.persistedName(),
                new SchemaSnapshot.WorkflowSchema(inputName, outputName, signals, new ArrayList<>(stepResults))
            );
        }

        return new SchemaSnapshot(SchemaSnapshot.CURRENT_FORMAT_VERSION, topics, workflows, types);
    }

    private void collectReachable(TypeMirror type, Map<String, SchemaSnapshot.TypeSchema> out) {
        if (type instanceof ArrayType array) {
            collectReachable(array.getComponentType(), out);
            return;
        }
        if (type instanceof WildcardType wt) {
            if (wt.getExtendsBound() != null) {
                collectReachable(wt.getExtendsBound(), out);
            }
            return;
        }
        if (!(type instanceof DeclaredType dt) || !(dt.asElement() instanceof TypeElement te)) {
            return;
        }
        for (TypeMirror arg : dt.getTypeArguments()) {
            collectReachable(arg, out);
        }

        String fqn = te.getQualifiedName().toString();
        if (fqn.startsWith("java.") || fqn.startsWith("javax.") || out.containsKey(fqn)) {
            return;
        }

        if (te.getKind() == ElementKind.ENUM) {
            List<String> constants = new ArrayList<>();
            for (Element enclosed : te.getEnclosedElements()) {
                if (enclosed.getKind() == ElementKind.ENUM_CONSTANT) {
                    constants.add(enclosed.getSimpleName().toString());
                }
            }
            Collections.sort(constants);
            out.put(fqn, new SchemaSnapshot.TypeSchema(SchemaSnapshot.TypeKind.ENUM, Map.of(), constants, List.of()));
            return;
        }

        if (te.getModifiers().contains(Modifier.SEALED)) {
            List<String> permitted = new ArrayList<>();
            // Reserve entry first to prevent cycles
            out.put(fqn, new SchemaSnapshot.TypeSchema(SchemaSnapshot.TypeKind.SEALED, Map.of(), List.of(), permitted));
            for (TypeMirror sub : te.getPermittedSubclasses()) {
                permitted.add(canonicalTypeName(sub));
                collectReachable(sub, out);
            }
            Collections.sort(permitted);
            return;
        }

        if (te.getKind() == ElementKind.RECORD) {
            Map<String, SchemaSnapshot.FieldSchema> fields = new TreeMap<>();
            out.put(fqn, new SchemaSnapshot.TypeSchema(SchemaSnapshot.TypeKind.RECORD, fields, List.of(), List.of()));
            for (RecordComponentElement comp : te.getRecordComponents()) {
                if (isJsonIgnored(comp)) {
                    continue;
                }
                String wireName = wireNameOf(comp, comp.getSimpleName().toString());
                boolean nullable = isNullable(comp, comp.asType());
                List<String> aliases = extractAliases(comp);
                fields.put(wireName, new SchemaSnapshot.FieldSchema(canonicalTypeName(comp.asType()), nullable, aliases));
                collectReachable(comp.asType(), out);
            }
            return;
        }

        if (te.getKind() == ElementKind.CLASS && !te.getModifiers().contains(Modifier.ABSTRACT)) {
            Map<String, SchemaSnapshot.FieldSchema> fields = new TreeMap<>();
            out.put(fqn, new SchemaSnapshot.TypeSchema(SchemaSnapshot.TypeKind.OBJECT, fields, List.of(), List.of()));
            for (Element enclosed : te.getEnclosedElements()) {
                if (enclosed instanceof VariableElement field && enclosed.getKind() == ElementKind.FIELD) {
                    if (field.getModifiers().contains(Modifier.STATIC)
                        || field.getModifiers().contains(Modifier.TRANSIENT)
                        || isJsonIgnored(field)) {
                        continue;
                    }
                    String wireName = wireNameOf(field, field.getSimpleName().toString());
                    boolean nullable = isNullable(field, field.asType());
                    List<String> aliases = extractAliases(field);
                    fields.put(wireName, new SchemaSnapshot.FieldSchema(canonicalTypeName(field.asType()), nullable, aliases));
                    collectReachable(field.asType(), out);
                }
            }
        }
    }

    private boolean isJsonIgnored(Element element) {
        AnnotationMirror ann = findAnnotationOnMember(element, JSON_IGNORE);
        if (ann == null) {
            return false;
        }
        AnnotationValue val = vardeTypes.annotationValue(ann, "value");
        return val == null || Boolean.TRUE.equals(val.getValue());
    }

    private String wireNameOf(Element element, String defaultName) {
        AnnotationMirror ann = findAnnotationOnMember(element, JSON_PROPERTY);
        if (ann != null) {
            String value = vardeTypes.annotationStringValue(ann, "value");
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return defaultName;
    }

    private List<String> extractAliases(Element element) {
        AnnotationMirror ann = findAnnotationOnMember(element, JSON_ALIAS);
        if (ann == null) {
            return List.of();
        }
        AnnotationValue val = vardeTypes.annotationValue(ann, "value");
        if (val == null || !(val.getValue() instanceof List<?> items)) {
            return List.of();
        }
        List<String> aliases = new ArrayList<>();
        for (Object item : items) {
            if (item instanceof AnnotationValue av && av.getValue() instanceof String s && !s.isBlank()) {
                aliases.add(s);
            }
        }
        Collections.sort(aliases);
        return aliases;
    }

    /**
     * Looks up an annotation on a field or record component, falling back to the record's accessor
     * method and backing field (since Jackson annotations like {@code @JsonAlias} target
     * {@code FIELD}/{@code METHOD}/{@code PARAMETER} rather than {@code RECORD_COMPONENT}).
     */
    private @Nullable AnnotationMirror findAnnotationOnMember(Element element, String fqn) {
        AnnotationMirror ann = vardeTypes.findAnnotation(element, fqn);
        if (ann != null) {
            return ann;
        }
        if (element instanceof RecordComponentElement comp) {
            ann = vardeTypes.findAnnotation(comp.getAccessor(), fqn);
            if (ann != null) {
                return ann;
            }
            Element enclosing = comp.getEnclosingElement();
            if (enclosing instanceof TypeElement owner) {
                for (Element enclosed : owner.getEnclosedElements()) {
                    if (enclosed.getKind() == ElementKind.FIELD
                        && enclosed.getSimpleName().equals(comp.getSimpleName())) {
                        ann = vardeTypes.findAnnotation(enclosed, fqn);
                        if (ann != null) {
                            return ann;
                        }
                    }
                }
            }
        }
        return null;
    }

    private boolean isNullable(Element element, TypeMirror type) {
        if (type.getKind().isPrimitive()) {
            return false;
        }
        if (vardeTypes.isSameType(type, "java.util.Optional")) {
            return true;
        }
        for (AnnotationMirror ann : element.getAnnotationMirrors()) {
            if (ann.getAnnotationType().asElement().getSimpleName().contentEquals("Nullable")) {
                return true;
            }
        }
        for (AnnotationMirror ann : type.getAnnotationMirrors()) {
            if (ann.getAnnotationType().asElement().getSimpleName().contentEquals("Nullable")) {
                return true;
            }
        }
        return false;
    }

    private static String canonicalTypeName(TypeMirror type) {
        if (type.getKind().isPrimitive() || type.getKind() == TypeKind.VOID) {
            return type.toString();
        }
        if (type instanceof ArrayType at) {
            return canonicalTypeName(at.getComponentType()) + "[]";
        }
        if (type instanceof DeclaredType dt && dt.asElement() instanceof TypeElement te) {
            String base = te.getQualifiedName().toString();
            if (dt.getTypeArguments().isEmpty()) {
                return base;
            }
            StringBuilder sb = new StringBuilder(base).append('<');
            for (int i = 0; i < dt.getTypeArguments().size(); i++) {
                if (i > 0) {
                    sb.append(", ");
                }
                sb.append(canonicalTypeName(dt.getTypeArguments().get(i)));
            }
            return sb.append('>').toString();
        }
        return type.toString();
    }
}
