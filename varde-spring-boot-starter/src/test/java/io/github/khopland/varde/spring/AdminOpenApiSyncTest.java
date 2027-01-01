package io.github.khopland.varde.spring;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.IntStream;

import io.github.khopland.varde.DecodeCheck;
import io.github.khopland.varde.DeletedTopic;
import io.github.khopland.varde.TaskExport;
import io.github.khopland.varde.VardeAdmin;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.springframework.core.ResolvableType;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.http.ResponseEntity;
import org.springframework.util.ClassUtils;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.yaml.snakeyaml.Yaml;
import tools.jackson.databind.BeanProperty;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.jsonFormatVisitors.JsonFormatVisitorWrapper;
import tools.jackson.databind.jsonFormatVisitors.JsonObjectFormatVisitor;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that {@code docs/admin-openapi.yaml} stays in lockstep with every endpoint declared on
 * {@link VardeAdminController}, {@link VardeRateLimitController} and {@link VardeScheduleController}, and with the fields of what
 * they read and write.
 */
class AdminOpenApiSyncTest {

    private static final List<Class<?>> CONTROLLERS = List.of(
        VardeAdminController.class,
        VardeRateLimitController.class,
        VardeScheduleController.class
    );

    /** Where the types of the schemas are. A nested one has the name of its owner in front, unless it is in the first ones. */
    private static final List<String> TYPES = List.of(
        "io.github.khopland.varde.spring.VardeAdminRequests$%s",
        "io.github.khopland.varde.spring.VardeRateLimitController$%s",
        "io.github.khopland.varde.%s",
        "io.github.khopland.varde.ratelimit.%s",
        "io.github.khopland.varde.recurring.%s"
    );

    /** What the methods answer whose return type doesn't tell. */
    private static final Map<String, Class<?>> UNTYPED_ANSWERS = Map.of(
        "deleteTopic", DeletedTopic.class,
        "decodeCheck", DecodeCheck[].class,
        "export", TaskExport.class
    );

    private static final Set<String> HTTP_METHODS = Set.of(
        "get", "post", "put", "delete", "patch", "head", "options"
    );

    @Test
    void openApiSpecMatchesControllerEndpoints() throws IOException {
        Path specPath = locateOpenApiSpec();
        Map<String, Object> spec = loadYaml(specPath);

        assertThat(spec.get("openapi")).isEqualTo("3.1.0");

        Set<String> controllerEndpoints = collectControllerEndpoints();
        Set<String> specEndpoints = collectSpecEndpoints(spec);

        assertThat(controllerEndpoints).isNotEmpty();
        assertThat(specEndpoints)
            .as("Endpoints in docs/admin-openapi.yaml must match those of the controllers")
            .containsExactlyInAnyOrderElementsOf(controllerEndpoints);

        verifyAllLocalRefsResolve(spec, spec);
    }

    @Test
    @SuppressWarnings("unchecked")
    void openApiSchemasHaveTheFieldsOfTheirTypes() throws IOException {
        Map<String, Object> spec = loadYaml(locateOpenApiSpec());
        Map<String, Map<String, Object>> schemas = (Map<String, Map<String, Object>>) resolveJsonPointer(spec, "components/schemas");
        assertThat(schemas).isNotNull();
        schemas.forEach((name, schema) -> {
            // Made by hand in the controllers, or described only in part
            if (name.equals("ErrorResponse") || name.equals("TaskExport")) {
                return;
            }
            Class<?> type = typeOf(name);
            if (type.isEnum()) {
                assertThat((List<String>) schema.get("enum")).as(name)
                    .containsExactlyInAnyOrderElementsOf(Arrays.stream(type.getEnumConstants()).map(Object::toString).toList());
                return;
            }
            Set<String> properties = ((Map<String, Object>) schema.get("properties")).keySet();
            assertThat(properties).as(name).containsExactlyInAnyOrderElementsOf(fieldsOf(type));
            assertThat(properties).as("required in " + name)
                .containsAll((List<String>) schema.getOrDefault("required", List.of()));
        });
    }

    @Test
    void openApiOperationsTakeAndAnswerTheTypesOfTheirMethods() throws IOException {
        Map<String, Object> spec = loadYaml(locateOpenApiSpec());
        List<String> compared = new ArrayList<>();
        for (Class<?> controller : CONTROLLERS) {
            for (Method method : controller.getDeclaredMethods()) {
                RequestMapping mapping = AnnotatedElementUtils.findMergedAnnotation(method, RequestMapping.class);
                if (mapping == null) {
                    continue;
                }
                String operation = mapping.method()[0].name().toLowerCase(Locale.ROOT);
                Map<?, ?> described = child(spec, "paths", mapping.path()[0], operation);
                String name = operation + " " + mapping.path()[0];

                ResolvableType answer = ResolvableType.forMethodReturnType(method);
                if (answer.resolve() == ResponseEntity.class) {
                    answer = answer.getGeneric(0);
                }
                Class<?> untyped = UNTYPED_ANSWERS.get(method.getName());
                assertThat(answer.resolve() == null || answer.resolve() == String.class)
                    .as(name + " says what it answers, or UNTYPED_ANSWERS does").isEqualTo(untyped != null);
                assertThat(typeIn(child(described, "responses", "200"))).as("answer of " + name)
                    .isEqualTo(describable(untyped != null ? ResolvableType.forClass(untyped) : answer));
                compared.add(name);
                ResolvableType body = IntStream.range(0, method.getParameterCount())
                    .filter(i -> method.getParameters()[i].isAnnotationPresent(RequestBody.class))
                    .mapToObj(i -> ResolvableType.forMethodParameter(method, i)).findFirst().orElse(ResolvableType.NONE);
                assertThat(typeIn(child(described, "requestBody"))).as("body of " + name).isEqualTo(describable(body));
            }
        }
        assertThat(compared).hasSizeGreaterThan(30);
    }

    /** The simple name of the type, in brackets if there is a list of them, "object" for a map, and "none" for nothing. */
    private static String describable(ResolvableType type) {
        Class<?> of = type.resolve();
        if (of == null) {
            return "none";
        }
        if (of == List.class || of.isArray()) {
            return "[" + describable(of.isArray() ? type.getComponentType() : type.getGeneric(0)) + "]";
        }
        return of == Map.class ? "object" : of.getSimpleName();
    }

    /** The same for the JSON schema of a body. */
    private static String typeIn(Map<?, ?> body) {
        return typeInSchema(child(body, "content", "application/json", "schema"));
    }

    private static String typeInSchema(Map<?, ?> schema) {
        if (schema.get("$ref") instanceof String ref) {
            return typeOf(ref.substring("#/components/schemas/".length())).getSimpleName();
        }
        if ("array".equals(schema.get("type"))) {
            return "[" + typeInSchema(child(schema, "items")) + "]";
        }
        return "object".equals(schema.get("type")) && !child(schema, "properties").isEmpty() ? "object" : "none";
    }

    /** Empty if there is none. */
    private static Map<?, ?> child(Map<?, ?> parent, String... names) {
        Map<?, ?> at = parent;
        for (String name : names) {
            at = at.get(name) instanceof Map<?, ?> next ? next : Map.of();
        }
        return at;
    }

    private static Class<?> typeOf(String schema) {
        // DiagnosticLocation is Diagnostic.Location
        String nested = schema.replaceFirst("^(Diagnostic|Diagnosis|TaskExplanation)(?=[A-Z])", "$1\\$");
        return TYPES.stream().map(type -> type.formatted(nested))
            .filter(type -> ClassUtils.isPresent(type, AdminOpenApiSyncTest.class.getClassLoader())).findFirst()
            .<Class<?>>map(type -> ClassUtils.resolveClassName(type, AdminOpenApiSyncTest.class.getClassLoader()))
            .orElseThrow(() -> new AssertionError("No type for the schema " + schema));
    }

    private static Set<String> fieldsOf(Class<?> type) {
        Set<String> fields = new TreeSet<>();
        new JsonMapper().acceptJsonFormatVisitor(type, new JsonFormatVisitorWrapper.Base() {
            @Override
            public JsonObjectFormatVisitor expectObjectFormat(JavaType of) {
                return new JsonObjectFormatVisitor.Base(getContext()) {
                    @Override
                    public void property(BeanProperty property) {
                        fields.add(property.getName());
                    }

                    @Override
                    public void optionalProperty(BeanProperty property) {
                        fields.add(property.getName());
                    }
                };
            }
        });
        return fields;
    }

    private static Set<String> collectControllerEndpoints() {
        Set<String> endpoints = new TreeSet<>();
        for (Class<?> controller : CONTROLLERS) {
            for (Method method : controller.getDeclaredMethods()) {
                RequestMapping mapping = AnnotatedElementUtils.findMergedAnnotation(method, RequestMapping.class);
                if (mapping == null) {
                    continue;
                }
                String[] paths = mapping.path().length > 0 ? mapping.path() : new String[] { "" };
                RequestMethod[] httpMethods = mapping.method();
                assertThat(httpMethods)
                    .as("Controller method %s.%s must declare explicit HTTP method(s)", controller.getSimpleName(), method.getName())
                    .isNotEmpty();
                for (RequestMethod httpMethod : httpMethods) {
                    for (String path : paths) {
                        endpoints.add(httpMethod.name() + " " + normalizePath(path));
                    }
                }
            }
        }
        return endpoints;
    }

    @SuppressWarnings("unchecked")
    private static Set<String> collectSpecEndpoints(Map<String, Object> spec) {
        Object rawPaths = spec.get("paths");
        assertThat(rawPaths).as("paths section in OpenAPI spec").isInstanceOf(Map.class);
        Map<String, Object> paths = (Map<String, Object>) rawPaths;

        Set<String> endpoints = new TreeSet<>();
        for (Map.Entry<String, Object> entry : paths.entrySet()) {
            String path = normalizePath(entry.getKey());
            assertThat(entry.getValue()).as("Path item for %s", path).isInstanceOf(Map.class);
            Map<String, Object> operations = (Map<String, Object>) entry.getValue();
            for (String key : operations.keySet()) {
                String lower = key.toLowerCase(Locale.ROOT);
                if (HTTP_METHODS.contains(lower)) {
                    endpoints.add(lower.toUpperCase(Locale.ROOT) + " " + path);
                }
            }
        }
        return endpoints;
    }

    private static void verifyAllLocalRefsResolve(Map<String, Object> root, @Nullable Object node) {
        if (node instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if ("$ref".equals(entry.getKey()) && entry.getValue() instanceof String ref && ref.startsWith("#/")) {
                    Object target = resolveJsonPointer(root, ref.substring(2));
                    assertThat(target).as("OpenAPI $ref target %s", ref).isNotNull();
                } else {
                    verifyAllLocalRefsResolve(root, entry.getValue());
                }
            }
        } else if (node instanceof List<?> list) {
            for (Object item : list) {
                verifyAllLocalRefsResolve(root, item);
            }
        }
    }

    private static @Nullable Object resolveJsonPointer(Map<String, Object> root, String pointer) {
        Object current = root;
        for (String segment : pointer.split("/")) {
            if (!(current instanceof Map<?, ?> map)) {
                return null;
            }
            current = map.get(segment);
            if (current == null) {
                return null;
            }
        }
        return current;
    }

    private static String normalizePath(String path) {
        String normalized = path.startsWith("/") ? path : "/" + path;
        if (normalized.length() > 1 && normalized.endsWith("/")) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        return normalized;
    }

    private static Path locateOpenApiSpec() {
        @Nullable Path dir = Path.of("").toAbsolutePath();
        while (dir != null) {
            Path candidate = dir.resolve("docs/admin-openapi.yaml");
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
            dir = dir.getParent();
        }
        throw new IllegalStateException("Could not locate docs/admin-openapi.yaml from " + Path.of("").toAbsolutePath());
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> loadYaml(Path path) throws IOException {
        try (var reader = Files.newBufferedReader(path)) {
            Object parsed = new Yaml().load(reader);
            assertThat(parsed).isInstanceOf(Map.class);
            return (Map<String, Object>) parsed;
        }
    }
}
