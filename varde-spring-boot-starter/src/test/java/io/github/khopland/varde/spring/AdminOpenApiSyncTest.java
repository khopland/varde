package io.github.khopland.varde.spring;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.yaml.snakeyaml.Yaml;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that {@code docs/admin-openapi.yaml} stays in lockstep with every endpoint declared on
 * {@link VardeAdminController} and {@link VardeRateLimitController}.
 */
class AdminOpenApiSyncTest {

    private static final List<Class<?>> CONTROLLERS = List.of(
        VardeAdminController.class,
        VardeRateLimitController.class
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
            .as("Endpoints in docs/admin-openapi.yaml must match VardeAdminController and VardeRateLimitController")
            .containsExactlyInAnyOrderElementsOf(controllerEndpoints);

        verifyAllLocalRefsResolve(spec, spec);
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
