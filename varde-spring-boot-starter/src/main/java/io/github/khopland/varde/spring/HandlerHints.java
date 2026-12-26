package io.github.khopland.varde.spring;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.workflow.Flow;

import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.BindingReflectionHintsRegistrar;
import org.springframework.aot.hint.ReflectionHints;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.beans.factory.aot.BeanRegistrationAotContribution;
import org.springframework.beans.factory.aot.BeanRegistrationAotProcessor;
import org.springframework.beans.factory.support.RegisteredBean;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.ResolvableType;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.util.ClassUtils;

/**
 * Lets a native image read and write what the handlers, workflows and feeds take, as far as the types of their beans tell.
 * What only a method body mentions, such as the result of a workflow step, is up to the application, with
 * {@code @RegisterReflectionForBinding}. Also lets Varde see which methods a feed handler has, and reads the payloads of
 * {@link VardeTask} and {@link VardeWorkflow} methods.
 */
final class HandlerHints implements BeanRegistrationAotProcessor {

    private static final String FEED_HANDLER = "io.github.khopland.varde.feed.FeedHandler";

    private static final boolean HAS_WORKFLOWS =
        ClassUtils.isPresent("io.github.khopland.varde.workflow.Flow", HandlerHints.class.getClassLoader());

    /** What has the types of its payloads as type arguments, by name so that the jars stay optional. */
    private static final List<Class<?>> SPECS = Stream.of(
            "io.github.khopland.varde.TopicSpec",
            "io.github.khopland.varde.workflow.WorkflowSpec",
            FEED_HANDLER,
            "io.github.khopland.varde.feed.PublishedFeed")
        .filter(name -> ClassUtils.isPresent(name, HandlerHints.class.getClassLoader()))
        .<Class<?>>map(name -> ClassUtils.resolveClassName(name, HandlerHints.class.getClassLoader()))
        .toList();

    @Override
    public @Nullable BeanRegistrationAotContribution processAheadOfTime(RegisteredBean bean) {
        Class<?>[] payloads = Stream.concat(Stream.of(payloadsOf(bean.getBeanType())), Stream.of(methodPayloads(bean.getBeanClass())))
            .distinct().toArray(Class<?>[]::new);
        Class<?> feedHandler = isFeedHandler(bean.getBeanClass()) ? bean.getBeanClass() : null;
        if (payloads.length == 0 && feedHandler == null) {
            return null;
        }
        return (context, _) -> {
            register(context.getRuntimeHints(), payloads);
            if (feedHandler != null) {
                registerMethods(context.getRuntimeHints().reflection(), feedHandler);
            }
        };
    }

    /** The payloads of the topics of {@link VardeTask} methods, whose methods {@code @Reflective} lets Spring call. */
    static Class<?>[] taskMethodPayloads(Class<?> type) {
        if (!AnnotationUtils.isCandidateClass(type, VardeTask.class)) {
            return new Class<?>[0];
        }
        Set<Class<?>> payloads = new LinkedHashSet<>();
        MethodIntrospector.selectMethods(type,
                (MethodIntrospector.MetadataLookup<VardeTask>) m -> AnnotatedElementUtils.findMergedAnnotation(m, VardeTask.class))
            .forEach((method, task) -> {
                if (task.value() != VardeTask.NoSpec.class) {
                    for (Class<?> payload : payloadsOf(ResolvableType.forClass(task.value()))) {
                        payloads.add(payload);
                    }
                    return;
                }
                for (int i = 0; i < method.getParameterCount(); i++) {
                    ResolvableType param = ResolvableType.forMethodParameter(method, i);
                    if (Task.class.isAssignableFrom(method.getParameterTypes()[i])) {
                        collect(param.as(Task.class).getGeneric(0), payloads);
                    } else {
                        collect(param, payloads);
                    }
                }
            });
        return payloads.toArray(Class<?>[]::new);
    }

    /** What the {@link VardeTask} and {@link VardeWorkflow} methods of a bean take and return. */
    private static Class<?>[] methodPayloads(Class<?> type) {
        return Stream.concat(Stream.of(taskMethodPayloads(type)), HAS_WORKFLOWS ? workflowMethodPayloads(type) : Stream.empty())
            .toArray(Class<?>[]::new);
    }

    /** The inputs and results of {@link VardeWorkflow} methods. The results of their steps show only in their code. */
    private static Stream<Class<?>> workflowMethodPayloads(Class<?> type) {
        Set<Class<?>> payloads = new LinkedHashSet<>();
        if (AnnotationUtils.isCandidateClass(type, VardeWorkflow.class)) {
            VardeWorkflowMethods.methodsOf(type).keySet().forEach(method -> {
                collect(ResolvableType.forMethodReturnType(method), payloads);
                for (int i = 0; i < method.getParameterCount(); i++) {
                    if (method.getParameterTypes()[i] != Flow.class) {
                        collect(ResolvableType.forMethodParameter(method, i), payloads);
                    }
                }
            });
        }
        return payloads.stream();
    }

    private static boolean isFeedHandler(Class<?> type) {
        return ClassUtils.getAllInterfacesForClassAsSet(type).stream().anyMatch(i -> i.getName().equals(FEED_HANDLER));
    }

    /** A feed looks up whether its handler overrides some methods, which may be in a class or interface above it. */
    private static void registerMethods(ReflectionHints reflection, Class<?> handler) {
        ClassUtils.getAllInterfacesForClassAsSet(handler).forEach(reflection::registerType);
        for (Class<?> type = handler; type != null && type != Object.class; type = type.getSuperclass()) {
            reflection.registerType(type);
        }
    }

    static void register(RuntimeHints hints, Class<?>... payloads) {
        new BindingReflectionHintsRegistrar().registerReflectionHints(hints.reflection(), payloads);
    }

    static Class<?>[] payloadsOf(ResolvableType type) {
        Set<Class<?>> payloads = new LinkedHashSet<>();
        for (Class<?> spec : SPECS) {
            for (ResolvableType payload : type.as(spec).getGenerics()) {
                collect(payload, payloads);
            }
        }
        return payloads.toArray(Class<?>[]::new);
    }

    /** Also what is in a {@code List<Order>} or an {@code Order[]}. */
    private static void collect(ResolvableType type, Set<Class<?>> payloads) {
        if (type.isArray()) {
            collect(type.getComponentType(), payloads);
            return;
        }
        Class<?> found = type.resolve();
        if (found != null && !found.isPrimitive() && !found.getName().startsWith("java.")) {
            payloads.add(found);
        }
        for (ResolvableType argument : type.getGenerics()) {
            collect(argument, payloads);
        }
    }
}
