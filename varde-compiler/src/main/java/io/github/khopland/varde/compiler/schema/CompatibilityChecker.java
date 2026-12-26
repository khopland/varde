package io.github.khopland.varde.compiler.schema;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Expand-and-contract rolling-deploy compatibility checker comparing a committed
 * {@link SchemaSnapshot} lockfile against the current compilation's extracted schema.
 */
public final class CompatibilityChecker {

    public record Finding(boolean breaking, String message, String fix) {}

    private CompatibilityChecker() {}

    public static List<Finding> check(SchemaSnapshot previous, SchemaSnapshot current) {
        List<Finding> findings = new ArrayList<>();
        checkTopics(previous.topics(), current.topics(), findings);
        checkWorkflows(previous.workflows(), current.workflows(), findings);
        checkTypes(previous.types(), current.types(), findings);
        return findings;
    }

    private static void checkTopics(
        Map<String, SchemaSnapshot.TopicSchema> prev,
        Map<String, SchemaSnapshot.TopicSchema> curr,
        List<Finding> findings
    ) {
        for (Map.Entry<String, SchemaSnapshot.TopicSchema> entry : prev.entrySet()) {
            String name = entry.getKey();
            SchemaSnapshot.TopicSchema oldTopic = entry.getValue();
            SchemaSnapshot.TopicSchema newTopic = curr.get(name);
            if (newTopic == null) {
                findings.add(new Finding(
                    true,
                    "Persisted topic '" + name + "' was removed or renamed.",
                    "Keep @VardeName(\"" + name + "\") or add TopicOptions.aliases(\"" + name + "\") before updating varde-schemas.lock.json."
                ));
                continue;
            }
            if (!Objects.equals(oldTopic.payload(), newTopic.payload())) {
                findings.add(new Finding(
                    true,
                    "Topic '" + name + "' changed payload type from " + oldTopic.payload() + " to " + newTopic.payload() + ".",
                    "Keep the existing payload type compatible or introduce a new topic version."
                ));
            }
        }
    }

    private static void checkWorkflows(
        Map<String, SchemaSnapshot.WorkflowSchema> prev,
        Map<String, SchemaSnapshot.WorkflowSchema> curr,
        List<Finding> findings
    ) {
        for (Map.Entry<String, SchemaSnapshot.WorkflowSchema> entry : prev.entrySet()) {
            String name = entry.getKey();
            SchemaSnapshot.WorkflowSchema oldWf = entry.getValue();
            SchemaSnapshot.WorkflowSchema newWf = curr.get(name);
            if (newWf == null) {
                findings.add(new Finding(
                    true,
                    "Persisted workflow '" + name + "' was removed or renamed.",
                    "Keep @VardeName(\"" + name + "\") while in-flight runs exist."
                ));
                continue;
            }
            if (!Objects.equals(oldWf.input(), newWf.input())) {
                findings.add(new Finding(
                    true,
                    "Workflow '" + name + "' changed input type from " + oldWf.input() + " to " + newWf.input() + ".",
                    "Evolve the existing input record compatibly instead of replacing its type."
                ));
            }
            if (!Objects.equals(oldWf.output(), newWf.output())) {
                findings.add(new Finding(
                    true,
                    "Workflow '" + name + "' changed output type from " + oldWf.output() + " to " + newWf.output() + ".",
                    "Evolve the existing output record compatibly instead of replacing its type."
                ));
            }
            for (Map.Entry<String, String> sig : oldWf.signals().entrySet()) {
                String newSigType = newWf.signals().get(sig.getKey());
                if (newSigType == null) {
                    findings.add(new Finding(
                        true,
                        "Workflow '" + name + "' removed signal '" + sig.getKey() + "' (" + sig.getValue() + ").",
                        "Keep handling signal '" + sig.getKey() + "' until all in-flight runs have drained."
                    ));
                } else if (!sig.getValue().equals(newSigType)) {
                    findings.add(new Finding(
                        true,
                        "Workflow '" + name + "' changed signal '" + sig.getKey() + "' type from " + sig.getValue() + " to " + newSigType + ".",
                        "Keep the signal payload type backward-compatible."
                    ));
                }
            }
        }
    }

    private static void checkTypes(
        Map<String, SchemaSnapshot.TypeSchema> prev,
        Map<String, SchemaSnapshot.TypeSchema> curr,
        List<Finding> findings
    ) {
        for (Map.Entry<String, SchemaSnapshot.TypeSchema> entry : prev.entrySet()) {
            String typeName = entry.getKey();
            SchemaSnapshot.TypeSchema oldType = entry.getValue();
            SchemaSnapshot.TypeSchema newType = curr.get(typeName);
            if (newType == null) {
                continue;
            }
            if (oldType.kind() != newType.kind()) {
                findings.add(new Finding(
                    true,
                    "Persisted type " + typeName + " changed kind from " + oldType.kind() + " to " + newType.kind() + ".",
                    "Keep the serialized representation kind stable across rolling deploys."
                ));
                continue;
            }
            switch (oldType.kind()) {
                case RECORD, OBJECT -> checkFields(typeName, oldType.fields(), newType.fields(), findings);
                case ENUM -> checkEnumConstants(typeName, oldType.enumConstants(), newType.enumConstants(), findings);
                case SEALED -> checkSealedSubtypes(typeName, oldType.permittedSubtypes(), newType.permittedSubtypes(), findings);
            }
        }
    }

    private static void checkFields(
        String typeName,
        Map<String, SchemaSnapshot.FieldSchema> oldFields,
        Map<String, SchemaSnapshot.FieldSchema> newFields,
        List<Finding> findings
    ) {
        // Index new fields by aliases as well as primary wire name
        Map<String, SchemaSnapshot.FieldSchema> newByAlias = new java.util.HashMap<>();
        for (SchemaSnapshot.FieldSchema fs : newFields.values()) {
            for (String alias : fs.aliases()) {
                newByAlias.put(alias, fs);
            }
        }

        for (Map.Entry<String, SchemaSnapshot.FieldSchema> entry : oldFields.entrySet()) {
            String fieldName = entry.getKey();
            SchemaSnapshot.FieldSchema oldField = entry.getValue();
            SchemaSnapshot.FieldSchema newField = newFields.get(fieldName);
            if (newField == null) {
                newField = newByAlias.get(fieldName);
            }
            if (newField == null) {
                findings.add(new Finding(
                    true,
                    "Persisted type " + typeName + " removed or renamed field '" + fieldName + "' without @JsonAlias(\"" + fieldName + "\").",
                    "Add @JsonAlias(\"" + fieldName + "\") on the renamed field, or keep '" + fieldName + "' until old rows drain."
                ));
                continue;
            }
            if (!oldField.type().equals(newField.type())) {
                findings.add(new Finding(
                    true,
                    "Persisted type " + typeName + " changed field '" + fieldName + "' type from " + oldField.type() + " to " + newField.type() + ".",
                    "Add a new @Nullable field instead of changing the type of '" + fieldName + "' in place."
                ));
            }
        }

        Set<String> oldNames = oldFields.keySet();
        for (Map.Entry<String, SchemaSnapshot.FieldSchema> entry : newFields.entrySet()) {
            String fieldName = entry.getKey();
            SchemaSnapshot.FieldSchema newField = entry.getValue();
            boolean existedBefore = oldNames.contains(fieldName)
                || newField.aliases().stream().anyMatch(oldNames::contains);
            if (!existedBefore && !newField.nullable()) {
                findings.add(new Finding(
                    true,
                    "Persisted type " + typeName + " added non-nullable field '" + fieldName + "' (" + newField.type()
                        + "). In-flight rows from older nodes will not contain it.",
                    "Mark '" + fieldName + "' as @Nullable or Optional<...> for expand-and-contract rolling deploys."
                ));
            }
        }
    }

    private static void checkEnumConstants(
        String typeName,
        List<String> oldConstants,
        List<String> newConstants,
        List<Finding> findings
    ) {
        Set<String> newSet = new HashSet<>(newConstants);
        for (String oldConst : oldConstants) {
            if (!newSet.contains(oldConst)) {
                findings.add(new Finding(
                    true,
                    "Persisted enum " + typeName + " removed constant '" + oldConst + "'.",
                    "Keep '" + oldConst + "' until all persisted rows using it have completed."
                ));
            }
        }
        Set<String> oldSet = new HashSet<>(oldConstants);
        for (String newConst : newConstants) {
            if (!oldSet.contains(newConst)) {
                findings.add(new Finding(
                    false,
                    "Persisted enum " + typeName + " added constant '" + newConst + "'. Older nodes in a rolling deploy cannot deserialize it yet.",
                    "Deploy readers that know '" + newConst + "' before writers start emitting it."
                ));
            }
        }
    }

    private static void checkSealedSubtypes(
        String typeName,
        List<String> oldSubtypes,
        List<String> newSubtypes,
        List<Finding> findings
    ) {
        Set<String> newSet = new HashSet<>(newSubtypes);
        for (String oldSub : oldSubtypes) {
            if (!newSet.contains(oldSub)) {
                findings.add(new Finding(
                    true,
                    "Persisted sealed type " + typeName + " removed permitted subtype " + oldSub + ".",
                    "Keep " + oldSub + " permitted until all persisted rows of that subtype have drained."
                ));
            }
        }
    }
}
