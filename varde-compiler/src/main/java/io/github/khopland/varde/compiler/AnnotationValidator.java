package io.github.khopland.varde.compiler;

import java.time.Duration;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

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
 * Validates Varde type-level and method-level declarations ({@code @VardeName}, {@code TopicSpec},
 * {@code WorkflowSpec}, {@code @VardeWorkflow}, {@code @VardeTask}, {@code @VardeScheduled}) and
 * populates {@link DiscoveredModel}.
 */
public final class AnnotationValidator {

    private static final Set<String> WITHOUT_TRANSACTION = Set.of("NOT_SUPPORTED", "NEVER", "SUPPORTS");
    private static final Set<String> CRON_MACROS = Set.of(
        "@hourly", "@daily", "@midnight", "@weekly", "@monthly", "@yearly", "@annually"
    );
    private static final Pattern SHORT_DURATION = Pattern.compile("^\\d+(ms|s|m|h|d)$");

    private final VardeTypes vardeTypes;
    private final Diagnostics diagnostics;
    private final DiscoveredModel model;

    public AnnotationValidator(VardeTypes vardeTypes, Diagnostics diagnostics, DiscoveredModel model) {
        this.vardeTypes = vardeTypes;
        this.diagnostics = diagnostics;
        this.model = model;
    }

    public void validateType(TypeElement type) {
        validateVardeNameAnnotation(type);
        validateTopicSpecType(type);
        validateWorkflowSpecType(type);

        for (Element enclosed : type.getEnclosedElements()) {
            if (enclosed instanceof ExecutableElement method && enclosed.getKind() == ElementKind.METHOD) {
                validateMethod(type, method);
            } else if (enclosed instanceof TypeElement nested) {
                validateType(nested);
            }
        }
    }

    private void validateVardeNameAnnotation(TypeElement type) {
        AnnotationMirror mirror = vardeTypes.findAnnotation(type, VardeTypes.VARDE_NAME);
        if (mirror == null) {
            return;
        }
        String value = vardeTypes.annotationStringValue(mirror, "value");
        if (value == null || !VardeTypes.isValidPersistedName(value)) {
            diagnostics.report(
                VardeRule.INVALID_NAME,
                type,
                "@VardeName(\"" + (value == null ? "" : value) + "\") on " + type.getSimpleName()
                    + " is not a valid persisted name (must match ^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$).",
                "Use a non-blank name starting with an alphanumeric character, e.g. \"order-fulfillment\"."
            );
        }
    }

    private void validateTopicSpecType(TypeElement type) {
        String fqn = type.getQualifiedName().toString();
        if (VardeTypes.CORE_TOPIC_SPI_BASES.contains(fqn) || !vardeTypes.isSubtype(type, VardeTypes.TOPIC_SPEC)) {
            return;
        }
        if (type.getModifiers().contains(Modifier.ABSTRACT) && type.getKind() == ElementKind.CLASS) {
            return;
        }

        // Check if this is a user-defined spec interface or concrete handler implementing TopicSpec directly.
        boolean implementsUserSpecInterface = hasUserSubInterface(type, VardeTypes.TOPIC_SPEC, VardeTypes.CORE_TOPIC_SPI_BASES);
        boolean isSpecInterface = type.getKind() == ElementKind.INTERFACE;

        List<TypeMirror> typeArgs = vardeTypes.findSuperInterfaceTypeArguments(type.asType(), VardeTypes.TOPIC_SPEC);
        TypeMirror payloadType = (typeArgs != null && !typeArgs.isEmpty()) ? typeArgs.getFirst() : null;
        boolean keyOnly = vardeTypes.isSubtype(type, VardeTypes.KEY_TOPIC_SPEC)
            || (payloadType != null && vardeTypes.isSameType(payloadType, "java.lang.Void"));

        if (isSpecInterface || !implementsUserSpecInterface) {
            String persistedName = vardeTypes.resolvedPersistedName(type);
            if (vardeTypes.explicitVardeName(type) == null && type.getTypeParameters().isEmpty()) {
                diagnostics.report(
                    VardeRule.MISSING_NAME,
                    type,
                    type.getSimpleName() + " implements TopicSpec without @VardeName; persisted name defaults to \""
                        + persistedName + "\" and will change if the class is renamed.",
                    "Add @VardeName(\"" + persistedName + "\") to pin the persisted topic name."
                );
            }
            if (type.getTypeParameters().isEmpty()) {
                model.registerTopic(new DiscoveredModel.TopicEntry(persistedName, type, payloadType, keyOnly));
                model.recordPersistedName("topic", persistedName, type, fqn);
            }
        }
    }

    private void validateWorkflowSpecType(TypeElement type) {
        String fqn = type.getQualifiedName().toString();
        if (VardeTypes.CORE_WORKFLOW_SPI_BASES.contains(fqn) || !vardeTypes.isSubtype(type, VardeTypes.WORKFLOW_SPEC)) {
            return;
        }
        if (type.getModifiers().contains(Modifier.ABSTRACT) && type.getKind() == ElementKind.CLASS) {
            return;
        }

        boolean implementsUserSpecInterface = hasUserSubInterface(type, VardeTypes.WORKFLOW_SPEC, VardeTypes.CORE_WORKFLOW_SPI_BASES);
        boolean isSpecInterface = type.getKind() == ElementKind.INTERFACE;

        List<TypeMirror> typeArgs = vardeTypes.findSuperInterfaceTypeArguments(type.asType(), VardeTypes.WORKFLOW_SPEC);
        TypeMirror inputType = (typeArgs != null && typeArgs.size() >= 1) ? typeArgs.get(0) : null;
        TypeMirror outputType = (typeArgs != null && typeArgs.size() >= 2) ? typeArgs.get(1) : null;

        if (isSpecInterface || !implementsUserSpecInterface) {
            String persistedName = vardeTypes.resolvedPersistedName(type);
            if (vardeTypes.explicitVardeName(type) == null && type.getTypeParameters().isEmpty()) {
                diagnostics.report(
                    VardeRule.MISSING_NAME,
                    type,
                    type.getSimpleName() + " implements WorkflowSpec without @VardeName; persisted name defaults to \""
                        + persistedName + "\" and will change if the class is renamed.",
                    "Add @VardeName(\"" + persistedName + "\") to pin the persisted workflow name."
                );
            }
            if (type.getTypeParameters().isEmpty()) {
                model.getOrCreateWorkflow(persistedName, type, inputType, outputType);
                model.recordPersistedName("workflow", persistedName, type, fqn);
            }
        }
    }

    private boolean hasUserSubInterface(TypeElement type, String rootSpecFqn, Set<String> coreBases) {
        for (TypeMirror iface : type.getInterfaces()) {
            if (iface instanceof DeclaredType dt && dt.asElement() instanceof TypeElement te) {
                String ifaceFqn = te.getQualifiedName().toString();
                if (!coreBases.contains(ifaceFqn) && vardeTypes.isSubtype(te, rootSpecFqn)) {
                    return true;
                }
            }
        }
        return false;
    }

    private void validateMethod(TypeElement owner, ExecutableElement method) {
        AnnotationMirror wfAnn = vardeTypes.findAnnotation(method, VardeTypes.VARDE_WORKFLOW);
        AnnotationMirror taskAnn = vardeTypes.findAnnotation(method, VardeTypes.VARDE_TASK);
        AnnotationMirror schedAnn = vardeTypes.findAnnotation(method, VardeTypes.VARDE_SCHEDULED);

        if (taskAnn != null && schedAnn != null) {
            diagnostics.report(
                VardeRule.TASK_SIGNATURE,
                method,
                "Method '" + method.getSimpleName() + "' cannot have both @VardeTask and @VardeScheduled.",
                "Split into two methods or keep only one of @VardeTask / @VardeScheduled."
            );
        }
        if (wfAnn != null) {
            validateVardeWorkflowMethod(owner, method, wfAnn);
        }
        if (taskAnn != null) {
            validateVardeTaskMethod(method, taskAnn);
        }
        if (schedAnn != null) {
            validateVardeScheduledMethod(method, schedAnn);
        }
    }

    private void validateVardeWorkflowMethod(TypeElement owner, ExecutableElement method, AnnotationMirror wfAnn) {
        if (method.getModifiers().contains(Modifier.STATIC)) {
            diagnostics.report(
                VardeRule.WORKFLOW_SIGNATURE,
                method,
                "@VardeWorkflow method '" + method.getSimpleName() + "' is static. VardeSpring invokes workflow methods on bean instances.",
                "Remove the static modifier."
            );
        }

        checkTransactionalWorkflow(owner, method);

        int flowCount = 0;
        @Nullable VariableElement inputParam = null;
        int extraParams = 0;
        for (VariableElement param : method.getParameters()) {
            if (vardeTypes.isSameType(param.asType(), VardeTypes.FLOW)) {
                flowCount++;
            } else if (inputParam == null) {
                inputParam = param;
            } else {
                extraParams++;
            }
        }
        if (flowCount == 0) {
            diagnostics.report(
                VardeRule.WORKFLOW_SIGNATURE,
                method,
                "@VardeWorkflow method '" + method.getSimpleName() + "' takes no Flow parameter.",
                "Add a Flow parameter (e.g. " + method.getSimpleName() + "(..., Flow flow))."
            );
        } else if (flowCount > 1 || extraParams > 0) {
            diagnostics.report(
                VardeRule.WORKFLOW_SIGNATURE,
                method,
                "@VardeWorkflow method '" + method.getSimpleName() + "' takes more than a Flow and one input parameter.",
                "Combine multiple inputs into a single record parameter."
            );
        }

        String value = vardeTypes.annotationStringValue(wfAnn, "value");
        boolean hasValue = value != null && !value.isBlank();
        List<DeclaredType> specTypes = extractClassArray(wfAnn, "spec");
        int configured = (hasValue ? 1 : 0) + specTypes.size();
        if (configured != 1) {
            diagnostics.report(
                VardeRule.WORKFLOW_SIGNATURE,
                method,
                "@VardeWorkflow on '" + method.getSimpleName() + "' must specify either a non-blank name or a single spec class.",
                "Use either @VardeWorkflow(\"my-workflow\") or @VardeWorkflow(spec = MyWorkflowSpec.class)."
            );
            return;
        }

        TypeMirror actualInput = inputParam == null ? vardeTypes.boxed(vardeTypes.types().getNoType(TypeKind.VOID)) : vardeTypes.boxed(inputParam.asType());
        TypeMirror actualReturn = vardeTypes.boxed(method.getReturnType());

        if (value != null && !value.isBlank()) {
            if (!VardeTypes.isValidPersistedName(value)) {
                diagnostics.report(
                    VardeRule.INVALID_NAME,
                    method,
                    "@VardeWorkflow(\"" + value + "\") on '" + method.getSimpleName() + "' is not a valid workflow name.",
                    "Use a name matching ^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$."
                );
            } else {
                model.getOrCreateWorkflow(value, null, actualInput, actualReturn);
                model.recordPersistedName("workflow", value, method, owner.getQualifiedName() + "#" + method.getSimpleName());
            }
            return;
        }

        DeclaredType specDeclared = specTypes.getFirst();
        if (!(specDeclared.asElement() instanceof TypeElement specElement)) {
            return;
        }
        List<TypeMirror> specArgs = vardeTypes.findSuperInterfaceTypeArguments(specDeclared, VardeTypes.WORKFLOW_SPEC);
        if (specArgs == null || specArgs.size() < 2) {
            return;
        }
        TypeMirror declaredInput = specArgs.get(0);
        TypeMirror declaredOutput = specArgs.get(1);

        // Input: method may omit input (Void), otherwise method param must accept declaredInput
        if (inputParam != null && !vardeTypes.types().isAssignable(declaredInput, actualInput)) {
            diagnostics.report(
                VardeRule.WORKFLOW_SIGNATURE,
                method,
                "@VardeWorkflow method '" + method.getSimpleName() + "' takes " + actualInput
                    + ", but spec " + specElement.getSimpleName() + " declares input " + declaredInput + ".",
                "Change the input parameter type to " + declaredInput + "."
            );
        }
        // Output: method return must be assignable to declaredOutput (unless declaredOutput is Void and method returns void/Void)
        if (!vardeTypes.types().isAssignable(actualReturn, declaredOutput)) {
            diagnostics.report(
                VardeRule.WORKFLOW_SIGNATURE,
                method,
                "@VardeWorkflow method '" + method.getSimpleName() + "' returns " + actualReturn
                    + ", but spec " + specElement.getSimpleName() + " declares output " + declaredOutput + ".",
                "Change the return type to " + declaredOutput + "."
            );
        }
    }

    private void checkTransactionalWorkflow(TypeElement owner, ExecutableElement method) {
        AnnotationMirror tx = vardeTypes.findAnnotation(method, VardeTypes.SPRING_TRANSACTIONAL);
        boolean inherited = false;
        if (tx == null) {
            tx = vardeTypes.findAnnotation(owner, VardeTypes.SPRING_TRANSACTIONAL);
            inherited = tx != null;
        }
        if (tx != null) {
            AnnotationValue prop = vardeTypes.annotationValue(tx, "propagation");
            String propName = prop == null ? "REQUIRED" : prop.getValue().toString();
            if (!WITHOUT_TRANSACTION.contains(propName)) {
                String source = inherited ? " (inherited from class " + owner.getSimpleName() + ")" : "";
                diagnostics.report(
                    VardeRule.TRANSACTIONAL_WORKFLOW,
                    method,
                    "@VardeWorkflow method '" + method.getSimpleName() + "' is @Transactional" + source
                        + ". Holding a database transaction across workflow steps exhausts the connection pool and fails at startup.",
                    "Remove @Transactional or annotate the method with @Transactional(propagation = Propagation.NOT_SUPPORTED), and use flow.transact(...) for SQL."
                );
            }
            return;
        }

        AnnotationMirror jtx = vardeTypes.findAnnotation(method, VardeTypes.JAKARTA_TRANSACTIONAL);
        if (jtx == null) {
            jtx = vardeTypes.findAnnotation(owner, VardeTypes.JAKARTA_TRANSACTIONAL);
        }
        if (jtx != null) {
            AnnotationValue val = vardeTypes.annotationValue(jtx, "value");
            String txType = val == null ? "REQUIRED" : val.getValue().toString();
            if (!WITHOUT_TRANSACTION.contains(txType)) {
                diagnostics.report(
                    VardeRule.TRANSACTIONAL_WORKFLOW,
                    method,
                    "@VardeWorkflow method '" + method.getSimpleName() + "' is @jakarta.transaction.Transactional.",
                    "Remove @Transactional or use TxType.NOT_SUPPORTED, and use flow.transact(...) for SQL."
                );
            }
        }
    }

    private void validateVardeTaskMethod(ExecutableElement method, AnnotationMirror taskAnn) {
        if (method.getModifiers().contains(Modifier.STATIC)) {
            diagnostics.report(
                VardeRule.TASK_SIGNATURE,
                method,
                "@VardeTask method '" + method.getSimpleName() + "' is static.",
                "Remove the static modifier so Spring can invoke it on the bean."
            );
        }

        TypeMirror ret = method.getReturnType();
        boolean validReturn = ret.getKind() == TypeKind.VOID
            || vardeTypes.isSameType(ret, "java.lang.Void")
            || vardeTypes.isSameType(ret, VardeTypes.DECISION);
        if (!validReturn) {
            diagnostics.report(
                VardeRule.TASK_SIGNATURE,
                method,
                "@VardeTask method '" + method.getSimpleName() + "' returns " + ret
                    + ", which is not allowed (must return void, Void, or Decision).",
                "Change the return type to void or io.github.khopland.varde.Decision."
            );
        }

        int taskParams = 0;
        @Nullable VariableElement payloadParam = null;
        int extraParams = 0;
        for (VariableElement param : method.getParameters()) {
            if (vardeTypes.isSameType(param.asType(), VardeTypes.TASK)) {
                taskParams++;
            } else if (payloadParam == null) {
                payloadParam = param;
            } else {
                extraParams++;
            }
        }
        if (taskParams > 1 || extraParams > 0) {
            diagnostics.report(
                VardeRule.TASK_SIGNATURE,
                method,
                "@VardeTask method '" + method.getSimpleName() + "' may take at most the payload and one Task parameter.",
                "Remove extra parameters; keep only the payload and/or Task."
            );
        }

        AnnotationValue specVal = vardeTypes.annotationValue(taskAnn, "value");
        if (specVal != null && specVal.getValue() instanceof DeclaredType specDeclared && payloadParam != null) {
            List<TypeMirror> args = vardeTypes.findSuperInterfaceTypeArguments(specDeclared, VardeTypes.TOPIC_SPEC);
            if (args != null && !args.isEmpty()) {
                TypeMirror declaredPayload = args.getFirst();
                TypeMirror actualPayload = vardeTypes.boxed(payloadParam.asType());
                if (!vardeTypes.types().isAssignable(declaredPayload, actualPayload)) {
                    diagnostics.report(
                        VardeRule.TASK_SIGNATURE,
                        method,
                        "@VardeTask method '" + method.getSimpleName() + "' takes payload " + actualPayload
                            + ", but topic " + specDeclared.asElement().getSimpleName() + " declares " + declaredPayload + ".",
                        "Change the payload parameter type to " + declaredPayload + "."
                    );
                }
            }
        }
    }

    private void validateVardeScheduledMethod(ExecutableElement method, AnnotationMirror schedAnn) {
        if (method.getModifiers().contains(Modifier.STATIC)) {
            diagnostics.report(
                VardeRule.SCHEDULED_SIGNATURE,
                method,
                "@VardeScheduled method '" + method.getSimpleName() + "' is static.",
                "Remove the static modifier."
            );
        }

        TypeMirror ret = method.getReturnType();
        boolean validReturn = ret.getKind() == TypeKind.VOID
            || vardeTypes.isSameType(ret, "java.lang.Void")
            || vardeTypes.isSameType(ret, VardeTypes.DECISION);
        if (!validReturn) {
            diagnostics.report(
                VardeRule.SCHEDULED_SIGNATURE,
                method,
                "@VardeScheduled method '" + method.getSimpleName() + "' returns " + ret
                    + " (must return void, Void, or Decision).",
                "Change the return type to void or io.github.khopland.varde.Decision."
            );
        }

        List<? extends VariableElement> params = method.getParameters();
        if (params.size() > 1 || (params.size() == 1 && !vardeTypes.isSameType(params.getFirst().asType(), VardeTypes.TASK))) {
            diagnostics.report(
                VardeRule.SCHEDULED_SIGNATURE,
                method,
                "@VardeScheduled method '" + method.getSimpleName() + "' may only take no parameters or a single Task parameter.",
                "Remove unsupported parameters."
            );
        }

        String cron = vardeTypes.annotationStringValue(schedAnn, "cron");
        String fixedRate = vardeTypes.annotationStringValue(schedAnn, "fixedRate");
        String zone = vardeTypes.annotationStringValue(schedAnn, "zone");

        boolean hasCron = cron != null && !cron.isBlank();
        boolean hasFixedRate = fixedRate != null && !fixedRate.isBlank();
        if (hasCron == hasFixedRate) {
            diagnostics.report(
                VardeRule.SCHEDULED_SIGNATURE,
                method,
                "@VardeScheduled on '" + method.getSimpleName() + "' must set exactly one of cron or fixedRate.",
                "Set either cron = \"0 7 * * 1-5\" or fixedRate = \"15m\"."
            );
        }

        if (cron != null && !cron.isBlank() && !containsPlaceholder(cron)) {
            validateCronLiteral(method, cron.trim());
        }
        if (fixedRate != null && !fixedRate.isBlank() && !containsPlaceholder(fixedRate)) {
            validateFixedRateLiteral(method, fixedRate.trim());
        }
        if (zone != null && !zone.isBlank() && !containsPlaceholder(zone)) {
            try {
                ZoneId.of(zone.trim());
            } catch (Exception e) {
                diagnostics.report(
                    VardeRule.SCHEDULED_SIGNATURE,
                    method,
                    "@VardeScheduled zone '" + zone + "' is not a valid ZoneId.",
                    "Use an IANA time zone ID such as \"UTC\" or \"Europe/Oslo\"."
                );
            }
        }
    }

    private void validateCronLiteral(ExecutableElement method, String cron) {
        String lower = cron.toLowerCase(Locale.ROOT);
        if (CRON_MACROS.contains(lower)) {
            return;
        }
        if (cron.contains("?")) {
            diagnostics.report(
                VardeRule.SCHEDULED_SIGNATURE,
                method,
                "@VardeScheduled cron '" + cron + "' uses '?', which Varde's 5-field cron parser rejects.",
                "Replace '?' with '*'."
            );
            return;
        }
        String[] fields = Pattern.compile("\\s+").split(cron, -1);
        if (fields.length != 5) {
            diagnostics.report(
                VardeRule.SCHEDULED_SIGNATURE,
                method,
                "@VardeScheduled cron '" + cron + "' has " + fields.length + " fields; Varde uses standard 5-field Unix cron (minute hour dom month dow).",
                "Remove a leading seconds field or use a 5-field expression like \"0 7 * * 1-5\"."
            );
        }
    }

    private void validateFixedRateLiteral(ExecutableElement method, String fixedRate) {
        if (SHORT_DURATION.matcher(fixedRate).matches()) {
            return;
        }
        try {
            Duration d = Duration.parse(fixedRate);
            if (d.isZero() || d.isNegative()) {
                diagnostics.report(
                    VardeRule.SCHEDULED_SIGNATURE,
                    method,
                    "@VardeScheduled fixedRate '" + fixedRate + "' must be positive.",
                    "Use a positive duration such as \"15m\" or \"PT30S\"."
                );
            }
        } catch (DateTimeParseException e) {
            diagnostics.report(
                VardeRule.SCHEDULED_SIGNATURE,
                method,
                "@VardeScheduled fixedRate '" + fixedRate + "' is not a valid duration.",
                "Use a short duration like \"15m\", \"2h\", \"30s\" or ISO-8601 like \"PT30S\"."
            );
        }
    }

    private static boolean containsPlaceholder(String value) {
        return value.contains("${") && value.contains("}");
    }

    private List<DeclaredType> extractClassArray(AnnotationMirror mirror, String name) {
        AnnotationValue val = vardeTypes.annotationValue(mirror, name);
        if (val == null || !(val.getValue() instanceof List<?> list)) {
            return List.of();
        }
        java.util.ArrayList<DeclaredType> result = new java.util.ArrayList<>();
        for (Object item : list) {
            if (item instanceof AnnotationValue av && av.getValue() instanceof DeclaredType dt) {
                result.add(dt);
            }
        }
        return result;
    }
}
