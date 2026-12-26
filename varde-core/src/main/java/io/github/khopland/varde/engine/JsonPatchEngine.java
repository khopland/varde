package io.github.khopland.varde.engine;

import io.github.khopland.varde.JsonPatch;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JsonPointer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Applies {@link JsonPatch} operations to JSON payloads using Jackson 3.
 *
 * <p>Kept isolated from the rest of {@code varde-core} so {@code jackson-databind} remains an optional dependency.
 */
final class JsonPatchEngine {

    private static final boolean JACKSON_PRESENT = isJacksonPresent();

    private JsonPatchEngine() {}

    static void requireJackson() {
        if (!JACKSON_PRESENT) {
            throw new IllegalStateException(
                "Bulk JSON patching requires Jackson 3 (tools.jackson.core:jackson-databind) on the classpath");
        }
    }

    static byte[] apply(byte[] payload, JsonPatch patch) {
        requireJackson();
        return Impl.apply(payload, patch);
    }

    private static boolean isJacksonPresent() {
        try {
            Class.forName("tools.jackson.databind.json.JsonMapper", false, JsonPatchEngine.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    /** Inner class only loaded when Jackson is present. */
    private static final class Impl {

        private static final JsonMapper MAPPER = JsonMapper.builder().build();

        static byte[] apply(byte[] payload, JsonPatch patch) {
            JsonNode root = MAPPER.readTree(payload);
            if (root == null) {
                throw new IllegalArgumentException("Payload is empty");
            }
            for (JsonPatch.Op op : patch.operations()) {
                root = applyOp(root, op);
            }
            return MAPPER.writeValueAsBytes(root);
        }

        private static JsonNode applyOp(JsonNode root, JsonPatch.Op op) {
            return switch (op.kind()) {
                case ADD -> add(root, op.path(), parseValue(op.valueJson()));
                case REMOVE -> remove(root, op.path()).root();
                case REPLACE -> replace(root, op.path(), parseValue(op.valueJson()));
                case MOVE -> {
                    Removed removed = remove(root, Objects.requireNonNull(op.from()));
                    yield add(removed.root(), op.path(), removed.value());
                }
                case COPY -> {
                    JsonNode copied = read(root, Objects.requireNonNull(op.from())).deepCopy();
                    yield add(root, op.path(), copied);
                }
                case SET_IF_ABSENT -> setIfAbsent(root, op.path(), parseValue(op.valueJson()));
            };
        }

        private static JsonNode parseValue(@Nullable String valueJson) {
            try {
                JsonNode parsed = MAPPER.readTree(Objects.requireNonNull(valueJson, "valueJson").getBytes(StandardCharsets.UTF_8));
                if (parsed == null) {
                    throw new IllegalArgumentException("Invalid JSON value: " + valueJson);
                }
                return parsed;
            } catch (RuntimeException e) {
                throw new IllegalArgumentException("Invalid JSON value '" + valueJson + "': " + e.getMessage(), e);
            }
        }

        private static JsonNode read(JsonNode root, String path) {
            if (path.isEmpty()) {
                return root;
            }
            JsonNode found = root.at(JsonPointer.compile(path));
            if (found.isMissingNode()) {
                throw new IllegalArgumentException("Path not found: " + path);
            }
            return found;
        }

        private static Parent locateParent(JsonNode root, String path) {
            JsonPointer ptr = JsonPointer.compile(path);
            JsonPointer parentPtr = ptr.head();
            JsonPointer leafPtr = ptr.last();
            if (parentPtr == null || leafPtr == null) {
                throw new IllegalArgumentException("Invalid JSON Pointer: " + path);
            }
            JsonNode parent = parentPtr.matches() ? root : root.at(parentPtr);
            if (parent.isMissingNode()) {
                throw new IllegalArgumentException("Parent path not found for: " + path);
            }
            return new Parent(parent, leafPtr.getMatchingProperty());
        }

        private static JsonNode add(JsonNode root, String path, JsonNode value) {
            if (path.isEmpty()) {
                return value;
            }
            Parent target = locateParent(root, path);
            if (target.node() instanceof ObjectNode obj) {
                obj.set(target.token(), value);
                return root;
            }
            if (target.node() instanceof ArrayNode arr) {
                if ("-".equals(target.token())) {
                    arr.add(value);
                } else {
                    int idx = parseIndex(target.token(), arr.size(), true, path);
                    arr.insert(idx, value);
                }
                return root;
            }
            throw new IllegalArgumentException("Parent at '" + path + "' is neither an object nor an array");
        }

        private static JsonNode replace(JsonNode root, String path, JsonNode value) {
            if (path.isEmpty()) {
                return value;
            }
            Parent target = locateParent(root, path);
            if (target.node() instanceof ObjectNode obj) {
                if (!obj.has(target.token())) {
                    throw new IllegalArgumentException("Path not found for replace: " + path);
                }
                obj.set(target.token(), value);
                return root;
            }
            if (target.node() instanceof ArrayNode arr) {
                int idx = parseIndex(target.token(), arr.size(), false, path);
                arr.set(idx, value);
                return root;
            }
            throw new IllegalArgumentException("Parent at '" + path + "' is neither an object nor an array");
        }

        private static JsonNode setIfAbsent(JsonNode root, String path, JsonNode value) {
            if (path.isEmpty()) {
                return root.isNull() ? value : root;
            }
            Parent target = locateParent(root, path);
            if (target.node() instanceof ObjectNode obj) {
                JsonNode existing = obj.get(target.token());
                if (existing == null || existing.isNull()) {
                    obj.set(target.token(), value);
                }
                return root;
            }
            throw new IllegalArgumentException("SET_IF_ABSENT requires an object parent at: " + path);
        }

        private static Removed remove(JsonNode root, String path) {
            if (path.isEmpty()) {
                throw new IllegalArgumentException("Cannot remove root document");
            }
            Parent target = locateParent(root, path);
            if (target.node() instanceof ObjectNode obj) {
                if (!obj.has(target.token())) {
                    throw new IllegalArgumentException("Path not found for remove: " + path);
                }
                JsonNode removed = obj.remove(target.token());
                return new Removed(root, removed);
            }
            if (target.node() instanceof ArrayNode arr) {
                int idx = parseIndex(target.token(), arr.size(), false, path);
                JsonNode removed = arr.remove(idx);
                return new Removed(root, removed);
            }
            throw new IllegalArgumentException("Parent at '" + path + "' is neither an object nor an array");
        }

        private static int parseIndex(String token, int size, boolean allowEnd, String path) {
            int idx;
            try {
                idx = Integer.parseInt(token);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid array index '" + token + "' in " + path, e);
            }
            int max = allowEnd ? size : size - 1;
            if (idx < 0 || idx > max) {
                throw new IllegalArgumentException("Array index " + idx + " out of bounds [0.." + max + "] in " + path);
            }
            return idx;
        }

        private record Parent(JsonNode node, String token) {}

        private record Removed(JsonNode root, JsonNode value) {}
    }
}
