package io.github.khopland.varde.spring.test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.engine.Debugger;

import org.jspecify.annotations.Nullable;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.test.context.ContextConfigurationAttributes;
import org.springframework.test.context.ContextCustomizer;
import org.springframework.test.context.ContextCustomizerFactory;
import org.springframework.test.context.MergedContextConfiguration;
import org.springframework.test.context.TestContextAnnotationUtils;

/**
 * Adds {@link VardeTest}'s settings and fast test defaults as a property source that ranks above
 * application config files but below test properties, system properties and environment variables.
 */
final class VardeTestContextCustomizerFactory implements ContextCustomizerFactory {

    static final String EMBEDDED_POSTGRES_PROPERTY = "varde.test.embedded-postgres";
    static final String PROCESSING_PROPERTY = "varde.test.processing";
    static final String PROPERTY_SOURCE_NAME = "vardeTestDefaults";

    @Override
    public @Nullable ContextCustomizer createContextCustomizer(
        Class<?> testClass,
        List<ContextConfigurationAttributes> configAttributes
    ) {
        VardeTest annotation = TestContextAnnotationUtils.findMergedAnnotation(testClass, VardeTest.class);
        return annotation == null ? null : new Customizer(annotation.embeddedPostgres(), annotation.processing());
    }

    /** Record equality keeps Spring's context cache keyed by the settings that change the context. */
    private record Customizer(boolean embeddedPostgres, VardeTest.Processing processing) implements ContextCustomizer {

        @Override
        public void customizeContext(ConfigurableApplicationContext context, MergedContextConfiguration mergedConfig) {
            ConfigurableEnvironment env = context.getEnvironment();
            Map<String, Object> properties = new HashMap<>(Map.of(
                EMBEDDED_POSTGRES_PROPERTY, Boolean.toString(embeddedPostgres),
                PROCESSING_PROPERTY, processing.name(),
                "varde.heartbeat-interval", "200ms"
            ));
            if (!Debugger.startedThisJvm()) { // or else a test that stops at a breakpoint would lose its task
                properties.put("varde.node-lease", "2s");
            }
            MapPropertySource defaults = new MapPropertySource(PROPERTY_SOURCE_NAME, properties);
            MutablePropertySources sources = env.getPropertySources();
            if (sources.contains(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME)) {
                sources.addAfter(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, defaults);
            } else {
                sources.addLast(defaults);
            }
        }
    }
}
