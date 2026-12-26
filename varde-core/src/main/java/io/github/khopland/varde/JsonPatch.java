package io.github.khopland.varde;

import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * A declarative list of JSON payload edits (RFC 6902 JSON Patch plus {@link Kind#SET_IF_ABSENT}) for
 * {@link VardeAdmin#previewPatch} and {@link VardeAdmin#reviveWithPatch}.
 *
 * <p>Paths use RFC 6901 JSON Pointer syntax (for example {@code "/currency"} or {@code "/customer/tier"}).
 */
public record JsonPatch(List<Op> operations) {

    public JsonPatch {
        Objects.requireNonNull(operations, "operations");
        if (operations.isEmpty()) {
            throw new IllegalArgumentException("operations must not be empty");
        }
        operations = List.copyOf(operations);
    }

    /** Convenience factory from one or more operations. */
    public static JsonPatch of(Op... operations) {
        return new JsonPatch(List.of(operations));
    }

    /** RFC 6902 {@code add}: sets an object field, inserts into an array (or appends at {@code "/-"}), or replaces the root. */
    public static Op add(String path, String valueJson) {
        return new Op(Kind.ADD, path, null, Objects.requireNonNull(valueJson, "valueJson"));
    }

    /** RFC 6902 {@code remove}: removes an existing object field or array element. */
    public static Op remove(String path) {
        return new Op(Kind.REMOVE, path, null, null);
    }

    /** RFC 6902 {@code replace}: replaces an existing object field, array element, or the root. */
    public static Op replace(String path, String valueJson) {
        return new Op(Kind.REPLACE, path, null, Objects.requireNonNull(valueJson, "valueJson"));
    }

    /** RFC 6902 {@code move}: removes the value at {@code from} and adds it at {@code path}. */
    public static Op move(String from, String path) {
        return new Op(Kind.MOVE, path, Objects.requireNonNull(from, "from"), null);
    }

    /** RFC 6902 {@code copy}: deep-copies the value at {@code from} and adds it at {@code path}. */
    public static Op copy(String from, String path) {
        return new Op(Kind.COPY, path, Objects.requireNonNull(from, "from"), null);
    }

    /** Sets {@code path} to {@code valueJson} only if the target is missing or JSON {@code null}. */
    public static Op setIfAbsent(String path, String valueJson) {
        return new Op(Kind.SET_IF_ABSENT, path, null, Objects.requireNonNull(valueJson, "valueJson"));
    }

    /** Patch operation kind. */
    public enum Kind {
        ADD,
        REMOVE,
        REPLACE,
        MOVE,
        COPY,
        SET_IF_ABSENT
    }

    /**
     * One JSON Patch operation.
     *
     * @param kind      operation kind
     * @param path      target RFC 6901 JSON Pointer ({@code ""} for root, or starting with {@code "/"})
     * @param from      source JSON Pointer for {@link Kind#MOVE} and {@link Kind#COPY}; {@code null} otherwise
     * @param valueJson raw JSON literal for {@link Kind#ADD}, {@link Kind#REPLACE} and {@link Kind#SET_IF_ABSENT}
     */
    public record Op(
        Kind kind,
        String path,
        @Nullable String from,
        @Nullable String valueJson
    ) {
        public Op {
            Objects.requireNonNull(kind, "kind");
            validatePointer(path, "path");
            switch (kind) {
                case ADD, REPLACE, SET_IF_ABSENT -> {
                    if (valueJson == null || valueJson.isBlank()) {
                        throw new IllegalArgumentException(kind + " requires a non-blank valueJson");
                    }
                }
                case MOVE, COPY -> validatePointer(from, "from");
                case REMOVE -> {}
            }
        }

        private static void validatePointer(@Nullable String pointer, String name) {
            if (pointer == null || (!pointer.isEmpty() && !pointer.startsWith("/"))) {
                throw new IllegalArgumentException(name + " must be empty or start with '/': " + pointer);
            }
        }
    }
}
