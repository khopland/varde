package io.github.khopland.varde.spring;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.Varde;

import org.springframework.boot.actuate.info.Info;
import org.springframework.boot.actuate.info.InfoContributor;
import org.springframework.util.ClassUtils;

/**
 * Zero-database-query Spring Boot Actuator {@link InfoContributor} exposing Varde engine metadata,
 * registered topic names, and active companion modules under {@code /actuator/info}.
 */
public final class VardeInfoContributor implements InfoContributor {

    private final Varde varde;
    private final VardeProperties properties;
    private final ClassLoader classLoader;

    public VardeInfoContributor(Varde varde, VardeProperties properties) {
        this(varde, properties, VardeInfoContributor.class.getClassLoader());
    }

    VardeInfoContributor(Varde varde, VardeProperties properties, ClassLoader classLoader) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.properties = Objects.requireNonNull(properties, "properties");
        this.classLoader = Objects.requireNonNull(classLoader, "classLoader");
    }

    @Override
    public void contribute(Info.Builder builder) {
        String version = Varde.class.getPackage().getImplementationVersion();
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("version", version != null ? version : "dev");
        details.put("schema", varde.schema());
        details.put("mode", properties.producerOnly() ? "producer-only" : "worker");
        if (properties.getNodeName() != null && !properties.getNodeName().isBlank()) {
            details.put("nodeName", properties.getNodeName());
        }
        details.put("running", varde.isRunning());
        details.put("healthy", varde.isHealthy());
        details.put("topics", varde.registeredTopics().stream().sorted().toList());
        details.put("modules", detectedModules(classLoader));
        builder.withDetail("varde", details);
    }

    private static Map<String, Boolean> detectedModules(ClassLoader cl) {
        Map<String, Boolean> modules = new LinkedHashMap<>();
        modules.put("ui", ClassUtils.isPresent("io.github.khopland.varde.ui.VardeUi", cl));
        modules.put("recurring", ClassUtils.isPresent("io.github.khopland.varde.recurring.VardeScheduler", cl));
        modules.put("feed", ClassUtils.isPresent("io.github.khopland.varde.feed.VardeFeeds", cl));
        modules.put("workflow", ClassUtils.isPresent("io.github.khopland.varde.workflow.VardeWorkflows", cl));
        modules.put("micrometer", ClassUtils.isPresent("io.github.khopland.varde.micrometer.MicrometerVardeObserver", cl));
        modules.put("opentelemetry", ClassUtils.isPresent("io.github.khopland.varde.opentelemetry.OpenTelemetryVardeObserver", cl));
        return modules;
    }
}
