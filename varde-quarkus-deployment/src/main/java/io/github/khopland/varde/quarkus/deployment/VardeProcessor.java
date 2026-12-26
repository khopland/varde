package io.github.khopland.varde.quarkus.deployment;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;

import io.github.khopland.varde.quarkus.runtime.VardeBuildTimeConfig;
import io.github.khopland.varde.quarkus.runtime.VardeDatabase;
import io.github.khopland.varde.quarkus.runtime.VardeLifecycle;
import io.github.khopland.varde.quarkus.runtime.VardeProducer;

import io.quarkus.agroal.spi.JdbcDataSourceBuildItem;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.BeanDiscoveryFinishedBuildItem;
import io.quarkus.arc.deployment.SyntheticBeanBuildItem;
import io.quarkus.arc.deployment.UnremovableBeanBuildItem;
import io.quarkus.arc.deployment.ValidationPhaseBuildItem.ValidationErrorBuildItem;
import io.quarkus.arc.processor.DotNames;
import io.quarkus.bootstrap.classloading.QuarkusClassLoader;
import io.quarkus.builder.item.SimpleBuildItem;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.deployment.Capabilities;
import io.quarkus.deployment.Capability;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.AdditionalIndexedClassesBuildItem;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.IndexDependencyBuildItem;
import io.quarkus.deployment.builditem.LaunchModeBuildItem;
import io.quarkus.deployment.metrics.MetricsCapabilityBuildItem;
import io.quarkus.devui.spi.page.CardPageBuildItem;
import io.quarkus.devui.spi.page.Page;
import io.quarkus.resteasy.reactive.spi.AdditionalResourceClassBuildItem;
import io.quarkus.runtime.LaunchMode;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.quarkus.runtime.metrics.MetricsFactory;
import io.quarkus.smallrye.health.deployment.spi.HealthBuildItem;
import jakarta.inject.Singleton;
import org.jboss.jandex.ClassInfo;
import org.jboss.jandex.DotName;
import org.jboss.jandex.IndexView;
import org.jboss.jandex.Type;

/** Adds Varde, and each part of it that the application has and doesn't turn off. Public only so that this module has some Javadoc. */
public final class VardeProcessor {
    static final String VARDE = "io.github.khopland.varde.";
    static final String RUNTIME = VARDE + "quarkus.runtime.";
    static final DotName PUBLISHED_FEED = DotName.createSimple(VARDE + "feed.PublishedFeed");
    /** The modules of Varde whose types the build looks at. */
    private static final List<String> INDEXED =
        List.of("varde-core", "varde-workflow", "varde-feed", "varde-feed-web", "varde-recurring", "varde-resilience", "varde-ui");

    /** Whether the application has Varde. */
    static final class Enabled implements BooleanSupplier {
        private final VardeBuildTimeConfig config;

        Enabled(VardeBuildTimeConfig config) {
            this.config = config;
        }

        @Override
        public boolean getAsBoolean() {
            return config.enabled();
        }
    }

    /** Which optional parts the application has. */
    static final class PartsBuildItem extends SimpleBuildItem {
        private final boolean workflow;
        private final boolean feed;
        private final boolean recurring;
        private final boolean metrics;
        private final boolean openTelemetry;
        private final boolean health;
        private final boolean ui;
        private final boolean admin;

        PartsBuildItem(VardeBuildTimeConfig config, Capabilities capabilities, Optional<MetricsCapabilityBuildItem> registry,
                       LaunchMode mode) {
            this.workflow = config.workflow().enabled() && has("workflow.VardeWorkflows");
            this.feed = config.feed().enabled() && has("feed.VardeFeeds");
            this.recurring = config.recurring().enabled() && has("recurring.VardeScheduler");
            this.metrics = config.metrics().enabled() && has("micrometer.MicrometerVardeObserver")
                && registry.isPresent() && registry.get().metricsSupported(MetricsFactory.MICROMETER);
            this.openTelemetry = config.opentelemetry().enabled() && has("opentelemetry.OpenTelemetryVardeObserver")
                && capabilities.isPresent(Capability.OPENTELEMETRY_TRACER);
            this.health = config.health().enabled() && capabilities.isPresent(Capability.SMALLRYE_HEALTH);
            this.ui = has("ui.VardeUi") && config.ui().enabled().orElse(mode == LaunchMode.DEVELOPMENT);
            this.admin = config.admin().enabled();
        }

        static boolean has(String type) {
            return QuarkusClassLoader.isClassPresentAtRuntime(VARDE + type);
        }

        boolean workflow() {
            return workflow;
        }

        boolean feed() {
            return feed;
        }

        boolean recurring() {
            return recurring;
        }
    }

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem("varde");
    }

    @BuildStep(onlyIf = Enabled.class)
    PartsBuildItem parts(VardeBuildTimeConfig config, Capabilities capabilities, Optional<MetricsCapabilityBuildItem> registry,
                         LaunchModeBuildItem mode) {
        return new PartsBuildItem(config, capabilities, registry, mode.getLaunchMode());
    }

    /** So that the build knows what a handler implements. */
    @BuildStep(onlyIf = Enabled.class)
    void index(BuildProducer<IndexDependencyBuildItem> dependencies) {
        INDEXED.stream().filter(VardeProcessor::isPresent)
            .forEach(module -> dependencies.produce(new IndexDependencyBuildItem("io.github.khopland.varde", module)));
    }

    private static boolean isPresent(String module) {
        return QuarkusClassLoader.isClassPresentAtRuntime(VARDE + switch (module) {
            case "varde-core" -> "Varde";
            case "varde-workflow" -> "workflow.VardeWorkflows";
            case "varde-feed" -> "feed.VardeFeeds";
            case "varde-feed-web" -> "feed.web.PublishedEntry";
            case "varde-recurring" -> "recurring.VardeScheduler";
            case "varde-resilience" -> "resilience.RateLimit";
            case "varde-ui" -> "ui.VardeUi";
            default -> throw new IllegalArgumentException(module);
        });
    }

    @BuildStep(onlyIf = Enabled.class)
    void checkDataSource(VardeBuildTimeConfig config, List<JdbcDataSourceBuildItem> dataSources,
                         BuildProducer<ValidationErrorBuildItem> errors) {
        String name = config.dataSource().orElse(DataSourceUtil.DEFAULT_DATASOURCE_NAME);
        Optional<String> kind = dataSources.stream().filter(found -> found.getName().equals(name))
            .map(JdbcDataSourceBuildItem::getDbKind).findFirst();
        if (kind.isEmpty()) {
            errors.produce(new ValidationErrorBuildItem(new ConfigurationException("Varde needs the data source " + name
                + ", which this application doesn't have. Set quarkus.varde.data-source to the name of one that it has.")));
        } else if (!kind.get().equals("postgresql")) {
            errors.produce(new ValidationErrorBuildItem(new ConfigurationException("Varde needs Postgres, but the data source "
                + name + " is " + kind.get() + ". Set quarkus.varde.data-source to the name of one with db-kind=postgresql.")));
        }
    }

    @BuildStep(onlyIf = Enabled.class)
    void beans(PartsBuildItem parts, Capabilities capabilities, VardeBuildTimeConfig config,
               BuildProducer<AdditionalBeanBuildItem> beans, BuildProducer<UnremovableBeanBuildItem> unremovable,
               BuildProducer<HealthBuildItem> health) {
        List<String> classes = new ArrayList<>(List.of(VardeDatabase.class.getName(), VardeProducer.class.getName(),
            VardeLifecycle.class.getName(), RUNTIME + "Schedules", RUNTIME + "FailureLogModule"));
        if (parts.workflow) {
            add(classes, "WorkflowModule", "WorkflowModule$Producer");
        }
        if (parts.feed) {
            add(classes, "FeedModule", "FeedModule$Producer");
        }
        if (parts.recurring) {
            add(classes, "RecurringModule", "RecurringModule$Producer");
        }
        if (parts.metrics) {
            add(classes, "MetricsModule");
            if (parts.workflow) {
                add(classes, "WorkflowMetricsModule");
            }
            if (parts.feed) {
                add(classes, "FeedMetricsModule");
            }
            if (parts.recurring) {
                add(classes, "RecurringMetrics");
            }
            if (PartsBuildItem.has("resilience.CircuitBreaker")) {
                add(classes, "ResilienceMetricsModule");
            }
        }
        if (parts.openTelemetry) {
            add(classes, "OpenTelemetryModule");
        }
        if (parts.ui) {
            add(classes, "UiServerModule");
            if (capabilities.isPresent(Capability.VERTX_HTTP)) {
                add(classes, "UiRoutes");
            }
            if (parts.workflow) {
                add(classes, "UiWorkflows");
            }
            if (parts.feed) {
                add(classes, "UiFeeds");
            }
        }
        beans.produce(AdditionalBeanBuildItem.builder().addBeanClasses(classes).setUnremovable()
            .setDefaultScope(DotNames.SINGLETON).build());
        if (parts.health) {
            health.produce(new HealthBuildItem(RUNTIME + "VardeHealthCheck", true));
            health.produce(new HealthBuildItem(RUNTIME + "WorkflowHealthCheck", parts.workflow));
            health.produce(new HealthBuildItem(RUNTIME + "FeedHealthCheck", parts.feed));
        }
        // Looked up by hand, or through an Instance of a supertype
        unremovable.produce(UnremovableBeanBuildItem.beanTypes(DotName.createSimple(VARDE + "TopicSpec"),
            DotName.createSimple(VARDE + "TopicHandlers"), DotName.createSimple(VARDE + "workflow.WorkflowHandler"),
            DotName.createSimple(VARDE + "workflow.WorkflowHandlers"), DotName.createSimple(VARDE + "feed.FeedHandler"),
            DotName.createSimple(VARDE + "feed.FeedPublication")));
    }

    private static void add(List<String> classes, String... names) {
        for (String name : names) {
            classes.add(RUNTIME + name);
        }
    }

    /** The beans of {@code varde-quarkus-junit}, of which some need an optional part. */
    @BuildStep(onlyIf = Enabled.class)
    void testKit(PartsBuildItem parts, LaunchModeBuildItem mode, List<JdbcDataSourceBuildItem> dataSources,
                 BuildProducer<AdditionalBeanBuildItem> beans) {
        String kit = VARDE + "quarkus.junit.";
        if (mode.getLaunchMode() != LaunchMode.TEST || !PartsBuildItem.has("quarkus.junit.TestBeans")) {
            return;
        }
        List<String> classes = new ArrayList<>(List.of(kit + "TestBeans"));
        if (parts.recurring) {
            classes.add(kit + "RecurringTestHook");
        }
        if (parts.workflow) {
            classes.add(kit + "WorkflowTestHook");
        }
        if (parts.feed) {
            classes.add(kit + "FeedTestHook");
        }
        if (dataSources.stream().anyMatch(JdbcDataSourceBuildItem::isDefault)) {
            classes.add(kit + "ObservedDataSource");
        }
        beans.produce(AdditionalBeanBuildItem.builder().addBeanClasses(classes).setUnremovable().build());
    }

    /** The admin REST API, at its path below {@code quarkus.rest.path}. */
    @BuildStep(onlyIf = Enabled.class)
    void admin(PartsBuildItem parts, Capabilities capabilities, VardeBuildTimeConfig config,
               BuildProducer<AdditionalIndexedClassesBuildItem> indexed, BuildProducer<AdditionalBeanBuildItem> beans) {
        if (!parts.admin) {
            return;
        }
        if (capabilities.isMissing(Capability.RESTEASY_REACTIVE_JSON_JACKSON)) {
            throw new ConfigurationException(
                "quarkus.varde.admin.enabled=true needs the dependency io.quarkus:quarkus-rest-jackson.");
        }
        List<String> resources = adminResources(parts);
        indexed.produce(new AdditionalIndexedClassesBuildItem(resources.toArray(String[]::new)));
        beans.produce(AdditionalBeanBuildItem.builder().addBeanClasses(resources)
            .addBeanClasses(RUNTIME + "AdminErrors$Answered", RUNTIME + "AdminErrors$Answering").setUnremovable().build());
    }

    @BuildStep(onlyIf = Enabled.class)
    void adminPaths(PartsBuildItem parts, VardeBuildTimeConfig config, CombinedIndexBuildItem index,
                    BuildProducer<AdditionalResourceClassBuildItem> resources) {
        if (!parts.admin) {
            return;
        }
        String root = config.admin().path().endsWith("/") ? config.admin().path().substring(0, config.admin().path().length() - 1)
            : config.admin().path();
        for (String resource : adminResources(parts)) {
            ClassInfo type = index.getIndex().getClassByName(resource);
            resources.produce(new AdditionalResourceClassBuildItem(type, root + switch (type.simpleName()) {
                case "FeedAdminResource" -> "/feeds";
                case "WorkflowAdminResource" -> "/flows";
                default -> "";
            }));
        }
    }

    static List<String> adminResources(PartsBuildItem parts) {
        List<String> resources = new ArrayList<>();
        add(resources, "AdminResource");
        if (parts.feed) {
            add(resources, "FeedAdminResource");
        }
        if (parts.workflow) {
            add(resources, "WorkflowAdminResource");
        }
        return resources;
    }

    /** A bean for each {@code PublishedFeed} interface, so that what appends events can have it injected. */
    @BuildStep(onlyIf = Enabled.class)
    void publishers(PartsBuildItem parts, CombinedIndexBuildItem index, BeanDiscoveryFinishedBuildItem discovered,
                    BuildProducer<SyntheticBeanBuildItem> beans) {
        if (!parts.feed) {
            return;
        }
        for (ClassInfo feed : publishedFeeds(index.getIndex())) {
            if (discovered.beanStream().withBeanType(feed.name()).isEmpty()) {
                beans.produce(SyntheticBeanBuildItem.create(feed.name())
                    .addType(Type.create(feed.name(), Type.Kind.CLASS)).scope(Singleton.class)
                    .addInjectionPoint(Type.create(DotName.createSimple(VARDE + "feed.VardeFeeds"), Type.Kind.CLASS))
                    .creator(io.github.khopland.varde.quarkus.runtime.PublisherCreator.class)
                    .param(io.github.khopland.varde.quarkus.runtime.PublisherCreator.FEED, feed).done());
            }
        }
    }

    static List<ClassInfo> publishedFeeds(IndexView index) {
        return index.getAllKnownSubinterfaces(PUBLISHED_FEED).stream()
            .filter(feed -> feed.typeParameters().isEmpty() && !feed.name().toString().startsWith(VARDE + "feed.")).toList();
    }

    @BuildStep(onlyIf = Enabled.class)
    void devUi(PartsBuildItem parts, Capabilities capabilities, VardeBuildTimeConfig config, LaunchModeBuildItem mode,
               BuildProducer<CardPageBuildItem> cards) {
        if (mode.getLaunchMode() != LaunchMode.DEVELOPMENT || !parts.ui || capabilities.isMissing(Capability.VERTX_HTTP)) {
            return;
        }
        CardPageBuildItem card = new CardPageBuildItem();
        card.addPage(Page.externalPageBuilder("Dashboard").url(config.ui().path()).icon("font-awesome-solid:list-check").isHtmlContent());
        cards.produce(card);
    }
}
