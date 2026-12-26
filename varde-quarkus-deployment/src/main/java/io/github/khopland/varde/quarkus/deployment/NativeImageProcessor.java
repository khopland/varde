package io.github.khopland.varde.quarkus.deployment;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Diagnosis;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.TopicHealthPolicy;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;

import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageProxyDefinitionBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourcePatternsBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveHierarchyBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ServiceProviderBuildItem;
import org.jboss.jandex.ClassInfo;
import org.jboss.jandex.DotName;
import org.jboss.jandex.IndexView;
import org.jboss.jandex.Type;

/** Tells a native image what Varde reads, and what it looks up by name. */
final class NativeImageProcessor {
    /** The interfaces whose type arguments are what an application stores. */
    private static final List<DotName> SPECS = Stream.of("TopicSpec", "workflow.WorkflowSpec", "workflow.WorkflowHandler",
        "feed.FeedHandler", "feed.PublishedFeed").map(name -> DotName.createSimple(VardeProcessor.VARDE + name)).toList();

    private static final List<Class<?>> CORE_JSON = List.of(VardeHealth.class, TopicHealthPolicy.class, Retention.class,
        Ordering.class, LaneBlocking.class, Insertion.class, VardeAdmin.class, TaskProgress.class, BatchInfo.class,
        TaskExplanation.class, Diagnosis.class, AdminAction.class);

    /** Types that the dashboard and the admin API write as JSON, together with the types nested in them. */
    private static final List<String> OTHER_JSON = List.of(
        "workflow.WorkflowAdmin", "workflow.WorkflowError", "workflow.ReplayResult", "workflow.RunStatus", "workflow.StepStatus",
        "workflow.EventKind", "workflow.StepDescriptor", "feed.FeedStatus", "feed.PartitionStatus", "feed.FeedHistoryEntry",
        "feed.ReplayStatus", "feed.PeekPage", "feed.web.SequenceJsonFormat", "feed.web.PublishedEntry", "ui.FlowsUiHandler",
        "ui.TasksUiHandler", "ui.UiJson", "ui.UiQueries");

    @BuildStep(onlyIf = VardeProcessor.Enabled.class)
    void varde(CombinedIndexBuildItem combined, VardeProcessor.PartsBuildItem parts,
               BuildProducer<NativeImageResourcePatternsBuildItem> resources, BuildProducer<ServiceProviderBuildItem> services,
               BuildProducer<ReflectiveClassBuildItem> reflective, BuildProducer<NativeImageProxyDefinitionBuildItem> proxies) {
        String root = VardeProcessor.VARDE.replace('.', '/');
        resources.produce(NativeImageResourcePatternsBuildItem.builder().includeGlobs(root + "db/**", root + "engine/sql/**",
            root + "resilience/sql/**", root + "feed/sql/**", root + "workflow/sql/**", root + "ui/**").build());
        services.produce(ServiceProviderBuildItem.allProvidersFromClassPath(VardeProcessor.VARDE + "engine.SchemaScripts"));
        for (String proxy : List.of("javax.sql.DataSource", "java.sql.Connection", "java.sql.Statement")) {
            proxies.produce(new NativeImageProxyDefinitionBuildItem(proxy));
        }
        // What the engine asks a pool for, by name
        reflective.produce(ReflectiveClassBuildItem.builder("io.agroal.api.AgroalDataSource", "io.agroal.api.AgroalDataSourceMetrics",
            "io.agroal.api.configuration.AgroalDataSourceConfiguration",
            "io.agroal.api.configuration.AgroalConnectionPoolConfiguration",
            "io.agroal.api.configuration.AgroalConnectionFactoryConfiguration", "io.agroal.api.security.SimplePassword")
            .methods().build());
        reflective.produce(ReflectiveClassBuildItem.builder(VardeProcessor.VARDE + "feed.FeedHandler",
            VardeProcessor.VARDE + "feed.RelayHandler").methods().build());

        IndexView index = combined.getIndex();
        Set<String> json = new HashSet<>();
        Stream.concat(CORE_JSON.stream().map(Class::getName), OTHER_JSON.stream().map(name -> VardeProcessor.VARDE + name))
            .forEach(name -> addJson(index, DotName.createSimple(name), json));
        VardeProcessor.adminResources(parts).forEach(name -> addJson(index, DotName.createSimple(name), json));
        reflective.produce(ReflectiveClassBuildItem.builder(json.toArray(String[]::new)).constructors().methods().fields().build());
    }

    /** Adds a type of Varde with those nested in it, and what the fields of a record hold. */
    private static void addJson(IndexView index, DotName name, Set<String> found) {
        ClassInfo type = name.toString().startsWith(VardeProcessor.VARDE) ? index.getClassByName(name) : null;
        if (type != null && found.add(name.toString())) {
            type.memberClasses().forEach(member -> addJson(index, member, found));
            type.recordComponents().forEach(component -> addJson(index, component.type(), found));
        }
    }

    private static void addJson(IndexView index, Type type, Set<String> found) {
        switch (type.kind()) {
            case CLASS -> addJson(index, type.name(), found);
            case ARRAY -> addJson(index, type.asArrayType().elementType(), found);
            case PARAMETERIZED_TYPE -> {
                addJson(index, type.name(), found);
                type.asParameterizedType().arguments().forEach(argument -> addJson(index, argument, found));
            }
            default -> {}
        }
    }

    @BuildStep(onlyIf = VardeProcessor.Enabled.class)
    void application(CombinedIndexBuildItem combined, List<HandlerMethodBuildItem> methods,
                     BuildProducer<ReflectiveClassBuildItem> reflective, BuildProducer<ReflectiveHierarchyBuildItem> payloads,
                     BuildProducer<NativeImageProxyDefinitionBuildItem> proxies) {
        IndexView index = combined.getIndex();
        List<Type> types = new ArrayList<>();
        for (HandlerMethodBuildItem found : methods) {
            types.addAll(found.info.parameterTypes());
            types.add(found.info.returnType());
        }
        for (DotName spec : SPECS) {
            for (ClassInfo type : Stream.concat(index.getAllKnownSubinterfaces(spec).stream(),
                index.getAllKnownImplementations(spec).stream()).toList()) {
                if (type.name().toString().startsWith(VardeProcessor.VARDE)) {
                    continue;
                }
                // Its name and the types of its interfaces are read when it is used, and a feed looks up which methods it has
                reflective.produce(ReflectiveClassBuildItem.builder(type.name().toString()).methods().build());
                Stream.concat(type.interfaceTypes().stream(), Stream.ofNullable(type.superClassType()))
                    .filter(parent -> parent.kind() == Type.Kind.PARAMETERIZED_TYPE)
                    .forEach(parent -> types.addAll(parent.asParameterizedType().arguments()));
            }
        }
        for (ClassInfo feed : VardeProcessor.publishedFeeds(index)) {
            proxies.produce(new NativeImageProxyDefinitionBuildItem(feed.name().toString()));
        }
        for (Type type : types) {
            payloads.produce(ReflectiveHierarchyBuildItem.builder(type).source("Varde").ignoreTypePredicate(name ->
                ReflectiveHierarchyBuildItem.DefaultIgnoreTypePredicate.INSTANCE.test(name)
                    || name.toString().startsWith(VardeProcessor.VARDE)).build());
        }
    }
}
