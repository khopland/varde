package io.github.khopland.varde.quarkus.deployment;

import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.quarkus.VardeScheduled;
import io.github.khopland.varde.quarkus.VardeTask;
import io.github.khopland.varde.quarkus.runtime.HandlerMethod;
import io.github.khopland.varde.quarkus.runtime.TaskMethods;
import io.github.khopland.varde.quarkus.runtime.WorkflowMethods;

import io.quarkus.arc.deployment.AutoAddScopeBuildItem;
import io.quarkus.arc.deployment.BeanDiscoveryFinishedBuildItem;
import io.quarkus.arc.deployment.InvokerFactoryBuildItem;
import io.quarkus.arc.deployment.SyntheticBeanBuildItem;
import io.quarkus.arc.deployment.UnremovableBeanBuildItem;
import io.quarkus.arc.deployment.ValidationPhaseBuildItem.ValidationErrorBuildItem;
import io.quarkus.arc.processor.BeanInfo;
import io.quarkus.arc.processor.BuiltinScope;
import io.quarkus.arc.processor.InvokerInfo;
import io.quarkus.core.Phase;
import io.quarkus.core.deployment.service.ServiceRegistrar;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import jakarta.inject.Singleton;
import org.jboss.jandex.AnnotationInstance;
import org.jboss.jandex.AnnotationValue;
import org.jboss.jandex.ClassInfo;
import org.jboss.jandex.DotName;
import org.jboss.jandex.IndexView;
import org.jboss.jandex.MethodInfo;
import org.jboss.jandex.Type;
import org.jspecify.annotations.Nullable;

/** Finds the methods with {@code @VardeTask}, {@code @VardeScheduled} and {@code @VardeWorkflow}. */
final class HandlerMethodProcessor {
    static final DotName TASK = DotName.createSimple(VardeTask.class);
    static final DotName SCHEDULED = DotName.createSimple(VardeScheduled.class);
    static final DotName WORKFLOW = DotName.createSimple("io.github.khopland.varde.quarkus.VardeWorkflow");
    private static final List<DotName> ANNOTATIONS = List.of(TASK, SCHEDULED, WORKFLOW);
    private static final DotName NAME = DotName.createSimple(VardeName.class);
    private static final DotName TASK_TYPE = DotName.createSimple(Task.class);
    private static final DotName DECISION = DotName.createSimple(Decision.class);
    private static final DotName VOID = DotName.createSimple(Void.class);
    private static final DotName FLOW = DotName.createSimple("io.github.khopland.varde.workflow.Flow");
    private static final DotName TRANSACTIONAL = DotName.createSimple("jakarta.transaction.Transactional");
    /** The types with which a method opens no transaction of its own. */
    private static final Set<String> WITHOUT_TRANSACTION = Set.of("NOT_SUPPORTED", "NEVER", "SUPPORTS");
    private static final Pattern WORD = Pattern.compile("(?<=[\\p{Ll}\\d])(?=\\p{Lu})|(?<=\\p{Lu})(?=\\p{Lu}\\p{Ll})|[_$]+");
    private static final String SCHEDULE_DOC = "docs/tasks.md#recurring-schedules-varde-recurring";
    private static final String WORKFLOW_DOC = "docs/workflows.md#workflows-as-plain-methods";

    /** Also for a class that only inherits such a method, which would be left out without a word else. */
    @BuildStep(onlyIf = VardeProcessor.Enabled.class)
    AutoAddScopeBuildItem scopes() {
        return AutoAddScopeBuildItem.builder().match((type, _, index) -> hasHandlers(type, index)).defaultScope(BuiltinScope.SINGLETON)
            .reason("It has methods with Varde's annotations").build();
    }

    @BuildStep(onlyIf = VardeProcessor.Enabled.class)
    UnremovableBeanBuildItem unremovable(CombinedIndexBuildItem index) {
        return new UnremovableBeanBuildItem(bean -> bean.isClassBean()
            && hasHandlers(bean.getTarget().orElseThrow().asClass(), index.getComputingIndex()));
    }

    private static boolean hasHandlers(ClassInfo type, IndexView index) {
        return methods(type, index).stream().anyMatch(method -> ANNOTATIONS.stream().anyMatch(method::hasDeclaredAnnotation));
    }

    @BuildStep(onlyIf = VardeProcessor.Enabled.class)
    void find(BeanDiscoveryFinishedBuildItem beans, CombinedIndexBuildItem index, InvokerFactoryBuildItem invokers,
              VardeProcessor.PartsBuildItem parts, BuildProducer<HandlerMethodBuildItem> found,
              BuildProducer<ValidationErrorBuildItem> errors) {
        for (BeanInfo bean : beans.beanStream().classBeans()) {
            ClassInfo type = bean.getTarget().orElseThrow().asClass();
            for (MethodInfo method : methods(type, index.getComputingIndex())) {
                List<AnnotationInstance> annotations = ANNOTATIONS.stream().filter(method::hasDeclaredAnnotation)
                    .map(method::declaredAnnotation).toList();
                if (annotations.isEmpty()) {
                    continue;
                }
                HandlerMethod described = describe(method, "");
                RuntimeException problem = annotations.size() > 1
                    ? described.error("has more than one of Varde's annotations", "Keep one of them.")
                    : check(type, method, described, annotations.getFirst(), parts);
                if (problem != null) {
                    errors.produce(new ValidationErrorBuildItem(problem));
                    continue;
                }
                InvokerInfo invoker = invokers.createInvoker(bean, method).withInstanceLookup().build();
                String invokerClass = invoker.getClassDesc().packageName().isEmpty() ? invoker.getClassDesc().displayName()
                    : invoker.getClassDesc().packageName() + "." + invoker.getClassDesc().displayName();
                found.produce(new HandlerMethodBuildItem(type, method, annotations.getFirst(), describe(method, invokerClass)));
            }
        }
    }

    /** The methods of a class and of its superclasses, without those that are overridden. */
    private static List<MethodInfo> methods(ClassInfo type, IndexView index) {
        List<MethodInfo> methods = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (ClassInfo at = type; at != null && !at.name().equals(DotName.OBJECT_NAME);
             at = at.superName() == null ? null : index.getClassByName(at.superName())) {
            for (MethodInfo method : at.methods()) {
                boolean own = Modifier.isPrivate(method.flags()) || Modifier.isStatic(method.flags());
                if (!method.isSynthetic() && (own || seen.add(method.name() + method.parameterTypes()))) {
                    methods.add(method);
                }
            }
        }
        return methods;
    }

    private static HandlerMethod describe(MethodInfo method, String invoker) {
        return new HandlerMethod(method.declaringClass().name().toString(), method.name(),
            method.parameterTypes().stream().map(type -> type.name().toString()).toList(), invoker);
    }

    private static @Nullable RuntimeException check(ClassInfo bean, MethodInfo method, HandlerMethod described,
                                                    AnnotationInstance annotation, VardeProcessor.PartsBuildItem parts) {
        String name = "@" + annotation.name().withoutPackagePrefix();
        if (Modifier.isStatic(method.flags()) || Modifier.isPrivate(method.flags())) {
            return described.error("is " + (Modifier.isStatic(method.flags()) ? "static" : "private") + ", but has " + name,
                "Make it an instance method that is not private.");
        }
        if (annotation.name().equals(WORKFLOW)) {
            return checkWorkflow(bean, method, described, annotation, parts);
        }
        Type returns = method.returnType();
        if (returns.kind() != Type.Kind.VOID && !returns.name().equals(DECISION) && !returns.name().equals(VOID)) {
            return described.error("returns " + returns.name().withoutPackagePrefix() + ", but has " + name, "Return void or a Decision.");
        }
        long tasks = method.parameterTypes().stream().filter(type -> type.name().equals(TASK_TYPE)).count();
        long payloads = method.parametersCount() - tasks;
        if (annotation.name().equals(SCHEDULED)) {
            if (payloads > 0) {
                return described.error("VRD-E304", "takes a payload, but has @VardeScheduled", "Take nothing or the Task.",
                    SCHEDULE_DOC, null);
            }
            if (string(annotation, "cron").isBlank() == string(annotation, "fixedRate").isBlank()) {
                return described.error("VRD-E304", "needs either cron or fixedRate in @VardeScheduled", "Set exactly one of them.",
                    SCHEDULE_DOC, null);
            }
            if (!parts.recurring()) {
                return described.error("VRD-E308", "has @VardeScheduled, which needs varde-recurring",
                    "Add the dependency io.github.khopland.varde:varde-recurring, and don't set quarkus.varde.recurring.enabled=false.",
                    SCHEDULE_DOC, null);
            }
            return tasks > 1 ? described.error("takes more than one Task", "Take at most one.") : null;
        }
        if (payloads > 1 || tasks > 1) {
            return described.error("takes more than one payload or task", "Take at most the payload and the Task.");
        }
        boolean spec = annotation.value() != null;
        String own = string(annotation, "name");
        String shared = method.hasDeclaredAnnotation(NAME) ? string(method.declaredAnnotation(NAME), "value") : "";
        if (spec && !(own + shared).isBlank()) {
            return described.error("sets both a TopicSpec and a topic name", "Keep one of them.");
        }
        if (!own.isBlank() && !shared.isBlank() && !own.equals(shared)) {
            return described.error("has one name in @VardeTask and another in @VardeName", "Keep one of them.");
        }
        if (!spec && (own + shared).isBlank()) {
            return described.error("has @VardeTask without a topic",
                "Set @VardeTask(name = \"...\"), add @VardeName(\"...\"), or pass a TopicSpec interface.");
        }
        for (String option : List.of("ordering", "laneBlocking", "replaceable")) {
            AnnotationValue value = annotation.value(option);
            if (value != null && values(value).size() > 1) {
                return described.error("sets more than one value for " + option + " in @VardeTask", "Set at most one.");
            }
        }
        return null;
    }

    private static @Nullable RuntimeException checkWorkflow(ClassInfo bean, MethodInfo method, HandlerMethod described,
                                                            AnnotationInstance annotation, VardeProcessor.PartsBuildItem parts) {
        if (!parts.workflow()) {
            return described.error("VRD-E308", "has @VardeWorkflow, but workflows are turned off",
                "Add the dependency io.github.khopland.varde:varde-workflow, and don't set quarkus.varde.workflow.enabled=false.",
                WORKFLOW_DOC, null);
        }
        long flows = method.parameterTypes().stream().filter(type -> type.name().equals(FLOW)).count();
        if (flows != 1) {
            return described.error("VRD-E305", "takes " + (flows == 0 ? "no Flow" : "more than one Flow") + ", but has @VardeWorkflow",
                "Take one Flow, and do the work in its steps.", WORKFLOW_DOC, null);
        }
        if (method.parametersCount() > 2) {
            return described.error("VRD-E305", "takes more than a Flow and one input, but has @VardeWorkflow",
                "Put what a run needs in one record.", WORKFLOW_DOC, null);
        }
        int names = (string(annotation, "value").isBlank() ? 0 : 1)
            + (annotation.value("spec") == null ? 0 : annotation.value("spec").asClassArray().length);
        if (names != 1) {
            return described.error("VRD-E305", "needs either a name or a spec in @VardeWorkflow", "Set exactly one of them.",
                WORKFLOW_DOC, null);
        }
        AnnotationInstance transactional = Stream.of(method.declaredAnnotation(TRANSACTIONAL), bean.declaredAnnotation(TRANSACTIONAL),
            method.declaringClass().declaredAnnotation(TRANSACTIONAL)).filter(found -> found != null).findFirst().orElse(null);
        if (transactional != null
            && !(transactional.value() != null && WITHOUT_TRANSACTION.contains(transactional.value().asEnum()))) {
            return described.error("VRD-E306", "has @VardeWorkflow, so it can't be @Transactional: the transaction would hold a"
                    + " connection while steps run, and undo nothing that they have done",
                "Remove @Transactional, or set it to NOT_SUPPORTED if it is on the class, and write to the database in flow.transact.",
                WORKFLOW_DOC, null);
        }
        return null;
    }

    @BuildStep(onlyIf = VardeProcessor.Enabled.class)
    SyntheticBeanBuildItem tasks(ServiceRegistrar services, List<HandlerMethodBuildItem> methods) {
        List<TaskMethods.FoundTask> tasks = methods.stream().filter(found -> found.annotation.name().equals(TASK))
            .map(HandlerMethodProcessor::task).toList();
        List<TaskMethods.FoundSchedule> schedules = methods.stream().filter(found -> found.annotation.name().equals(SCHEDULED))
            .map(HandlerMethodProcessor::schedule).toList();
        services.forService(TaskMethods.class).atPhase(Phase.STATIC_INIT).onStart(_ -> TaskMethods.create(tasks, schedules));
        return SyntheticBeanBuildItem.configure(TaskMethods.class).scope(Singleton.class).unremovable()
            .serviceValue(TaskMethods.class).done();
    }

    @BuildStep(onlyIf = VardeProcessor.Enabled.class)
    void workflows(ServiceRegistrar services, List<HandlerMethodBuildItem> methods, VardeProcessor.PartsBuildItem parts,
                   BuildProducer<SyntheticBeanBuildItem> beans) {
        if (!parts.workflow()) {
            return;
        }
        List<WorkflowMethods.Found> workflows = methods.stream().filter(found -> found.annotation.name().equals(WORKFLOW))
            .map(found -> new WorkflowMethods.Found(found.method, string(found.annotation, "value"),
                found.annotation.value("spec") == null ? "" : found.annotation.value("spec").asClassArray()[0].name().toString()))
            .toList();
        services.forService(WorkflowMethods.class).atPhase(Phase.STATIC_INIT).onStart(_ -> WorkflowMethods.create(workflows));
        beans.produce(SyntheticBeanBuildItem.configure(WorkflowMethods.class).scope(Singleton.class).unremovable()
            .serviceValue(WorkflowMethods.class).done());
    }

    private static TaskMethods.FoundTask task(HandlerMethodBuildItem found) {
        AnnotationInstance task = found.annotation;
        String own = string(task, "name");
        String name = !own.isBlank() || !found.info.hasDeclaredAnnotation(NAME) ? own
            : string(found.info.declaredAnnotation(NAME), "value");
        return new TaskMethods.FoundTask(found.method, task.value() == null ? "" : task.value().asClass().name().toString(), name,
            new TaskMethods.Options(first(task, "ordering"), first(task, "laneBlocking"), number(task, "concurrency"),
                number(task, "clusterConcurrency"), number(task, "batchSize"), number(task, "maxConcurrencyPerKey"),
                number(task, "maxAttempts"), first(task, "replaceable"), string(task, "executionTimeout"),
                number(task, "settingsVersion")));
    }

    private static TaskMethods.FoundSchedule schedule(HandlerMethodBuildItem found) {
        AnnotationInstance schedule = found.annotation;
        String name = string(schedule, "name");
        return new TaskMethods.FoundSchedule(found.method,
            name.isBlank() ? kebab(found.bean.simpleName()) + "." + kebab(found.info.name()) : name,
            string(schedule, "cron"), string(schedule, "fixedRate"),
            schedule.value("zone") == null ? "UTC" : schedule.value("zone").asString());
    }

    private static String kebab(String name) {
        String words = WORD.matcher(name).replaceAll("-");
        return (words.startsWith("-") ? words.substring(1) : words).toLowerCase(Locale.ROOT);
    }

    private static String string(AnnotationInstance annotation, String name) {
        AnnotationValue value = annotation.value(name);
        return value == null ? "" : value.asString();
    }

    private static int number(AnnotationInstance annotation, String name) {
        AnnotationValue value = annotation.value(name);
        return value == null ? -1 : value.asInt();
    }

    /** The one element of an array of enum constants or booleans, or empty. */
    private static String first(AnnotationInstance annotation, String name) {
        AnnotationValue value = annotation.value(name);
        List<String> all = value == null ? List.of() : values(value);
        return all.isEmpty() ? "" : all.getFirst();
    }

    private static List<String> values(AnnotationValue array) {
        return array.asArrayList().stream()
            .map(value -> value.kind() == AnnotationValue.Kind.ENUM ? value.asEnum() : String.valueOf(value.value())).toList();
    }
}
