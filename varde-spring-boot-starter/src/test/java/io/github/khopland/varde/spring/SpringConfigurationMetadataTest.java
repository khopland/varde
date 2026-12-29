package io.github.khopland.varde.spring;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.HeaderKey;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that {@code META-INF/additional-spring-configuration-metadata.json} merges cleanly into
 * {@code META-INF/spring-configuration-metadata.json}, that every deprecated property replacement points to a
 * real, non-deprecated property, and that every hint targets a valid property (or {@code .keys}/{@code .values}
 * suffix of a real map property).
 */
class SpringConfigurationMetadataTest {

    private static final String MERGED_RESOURCE = "META-INF/spring-configuration-metadata.json";
    private static final String ADDITIONAL_RESOURCE = "META-INF/additional-spring-configuration-metadata.json";

    private static JsonNode readMetadata(String resource) throws IOException {
        try (InputStream in = SpringConfigurationMetadataTest.class.getClassLoader().getResourceAsStream(resource)) {
            assertThat(in).as(resource).isNotNull();
            String json = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            return JsonMapper.builder().build().readTree(json);
        }
    }

    private static Map<String, JsonNode> indexByName(JsonNode arrayNode) {
        Map<String, JsonNode> byName = new LinkedHashMap<>();
        for (JsonNode entry : arrayNode) {
            String name = entry.path("name").asString();
            assertThat(name).as("metadata entry name").isNotBlank();
            assertThat(byName.put(name, entry))
                .as("duplicate metadata entry for '%s'", name)
                .isNull();
        }
        return byName;
    }

    @Test
    void mergedMetadataContainsExpectedPropertiesAndHints() throws IOException {
        JsonNode additional = readMetadata(ADDITIONAL_RESOURCE);
        assertThat(additional.path("properties").isArray()).isTrue();
        assertThat(additional.path("hints").isArray()).isTrue();

        JsonNode merged = readMetadata(MERGED_RESOURCE);
        assertThat(merged.path("properties").isArray()).isTrue();
        assertThat(merged.path("hints").isArray()).isTrue();

        Map<String, JsonNode> properties = indexByName(merged.path("properties"));
        Map<String, JsonNode> hints = indexByName(merged.path("hints"));

        assertThat(properties.keySet()).contains(
            "management.info.varde.enabled",
            "varde.test.observe-data-source",
            "varde.processing.enabled",
            "varde.processing.include",
            "varde.processing.exclude",
            "varde.mdc-headers",
            "varde.ui.bearer-token",
            "varde.ui.viewer-token",
            "varde.opentelemetry.enabled",
            "varde.defaults.dead-letter-auto-revive.enabled",
            "varde.defaults.health.enabled",
            "varde.feed.enabled",
            "varde.workflow.enabled"
        );

        assertThat(hints.keySet()).contains(
            "varde.headers.propagate",
            "varde.headers.mdc.keys",
            "varde.ui.path",
            "varde.admin.path",
            "varde.schema"
        );

        List<String> builtInHeaders = List.of(
            HeaderKey.CORRELATION_ID.name(),
            HeaderKey.TENANT_ID.name(),
            HeaderKey.ACTOR_ID.name()
        );
        assertThat(hintValues(hints.get("varde.headers.propagate"))).containsAll(builtInHeaders);
        assertThat(hintValues(hints.get("varde.headers.mdc.keys"))).containsAll(builtInHeaders);
        assertThat(hintValues(hints.get("varde.ui.path"))).contains("/varde");
        assertThat(hintValues(hints.get("varde.admin.path"))).contains("/varde/admin");
        assertThat(hintValues(hints.get("varde.schema"))).contains("varde");
    }

    @Test
    void everyDeprecatedReplacementPointsToRealNonDeprecatedProperty() throws IOException {
        JsonNode merged = readMetadata(MERGED_RESOURCE);
        Map<String, JsonNode> properties = indexByName(merged.path("properties"));

        int deprecatedCount = 0;
        int replacementCount = 0;
        for (Map.Entry<String, JsonNode> entry : properties.entrySet()) {
            JsonNode deprecation = entry.getValue().path("deprecation");
            if (deprecation.isMissingNode() || deprecation.isNull()) {
                continue;
            }
            deprecatedCount++;
            String name = entry.getKey();
            assertThat(deprecation.path("level").asString())
                .as("deprecation level for '%s'", name)
                .isEqualTo("error");
            assertThat(deprecation.path("reason").asString())
                .as("deprecation reason for '%s'", name)
                .isNotBlank();

            JsonNode replacementNode = deprecation.path("replacement");
            if (!replacementNode.isMissingNode() && !replacementNode.isNull()) {
                replacementCount++;
                String replacement = replacementNode.asString();
                assertThat(replacement)
                    .as("replacement for '%s'", name)
                    .isNotBlank();
                JsonNode target = properties.get(replacement);
                assertThat(target)
                    .as("replacement '%s' for deprecated property '%s' must exist in merged metadata", replacement, name)
                    .isNotNull();
                assertThat(target.has("deprecation"))
                    .as("replacement '%s' for deprecated property '%s' must not itself be deprecated", replacement, name)
                    .isFalse();
            }
        }

        assertThat(deprecatedCount).isGreaterThanOrEqualTo(8);
        assertThat(replacementCount).isGreaterThanOrEqualTo(4);
    }

    @Test
    void everyHintReferencesValidPropertyOrMapSuffix() throws IOException {
        JsonNode merged = readMetadata(MERGED_RESOURCE);
        Map<String, JsonNode> properties = indexByName(merged.path("properties"));
        Map<String, JsonNode> hints = indexByName(merged.path("hints"));

        assertThat(hints).isNotEmpty();
        for (Map.Entry<String, JsonNode> entry : hints.entrySet()) {
            String hintName = entry.getKey();
            JsonNode hint = entry.getValue();

            if (properties.containsKey(hintName)) {
                JsonNode target = properties.get(hintName);
                assertThat(target.has("deprecation"))
                    .as("hint '%s' should not target a deprecated property", hintName)
                    .isFalse();
            } else if (hintName.endsWith(".keys") || hintName.endsWith(".values")) {
                String baseName = hintName.substring(0, hintName.lastIndexOf('.'));
                JsonNode baseProperty = properties.get(baseName);
                assertThat(baseProperty)
                    .as("map hint '%s' must reference a real property '%s'", hintName, baseName)
                    .isNotNull();
                String type = baseProperty.path("type").asString();
                assertThat(type)
                    .as("base property '%s' for hint '%s' must be a Map", baseName, hintName)
                    .satisfiesAnyOf(
                        t -> assertThat(t).startsWith("java.util.Map<"),
                        t -> assertThat(t).isEqualTo("java.util.Map")
                    );
            } else {
                throw new AssertionError("Hint '" + hintName + "' does not match any property or map .keys/.values suffix");
            }

            JsonNode values = hint.path("values");
            JsonNode providers = hint.path("providers");
            assertThat(values.size() + providers.size())
                .as("hint '%s' must declare at least one value or provider", hintName)
                .isGreaterThan(0);
            for (JsonNode value : values) {
                assertThat(value.has("value") && !value.path("value").isNull())
                    .as("hint '%s' value entry must specify a value", hintName)
                    .isTrue();
            }
        }
    }

    private static List<String> hintValues(JsonNode hint) {
        assertThat(hint).isNotNull();
        return hint.path("values").valueStream()
            .map(v -> v.path("value").asString())
            .toList();
    }
}
