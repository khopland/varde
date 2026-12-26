package io.github.khopland.varde.compiler.schema;

import java.util.List;
import java.util.Map;

import org.jspecify.annotations.Nullable;

/** Canonical model of persisted Varde topics, workflows, and reachable payload types. */
public record SchemaSnapshot(
    int formatVersion,
    Map<String, TopicSchema> topics,
    Map<String, WorkflowSchema> workflows,
    Map<String, TypeSchema> types
) {
    public static final int CURRENT_FORMAT_VERSION = 1;

    public record TopicSchema(@Nullable String payload) {}

    public record WorkflowSchema(
        @Nullable String input,
        @Nullable String output,
        Map<String, String> signals,
        List<String> stepResults
    ) {}

    public enum TypeKind {
        RECORD,
        OBJECT,
        ENUM,
        SEALED
    }

    public record TypeSchema(
        TypeKind kind,
        Map<String, FieldSchema> fields,
        List<String> enumConstants,
        List<String> permittedSubtypes
    ) {}

    public record FieldSchema(
        String type,
        boolean nullable,
        List<String> aliases
    ) {}
}
