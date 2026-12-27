package io.github.khopland.varde.spring;

import java.util.LinkedHashSet;
import java.util.Set;
import java.util.stream.Stream;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicSpec;

import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.BindingReflectionHintsRegistrar;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.beans.factory.aot.BeanRegistrationAotContribution;
import org.springframework.beans.factory.aot.BeanRegistrationAotProcessor;
import org.springframework.beans.factory.support.RegisteredBean;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.ResolvableType;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.annotation.AnnotationUtils;

/**
 * Lets a native image read and write what the handlers take, as far as the types of their beans tell.
 * What only a method body mentions, such as the result of a {@code task.once} step, is up to the application, with
 * {@code @RegisterReflectionForBinding}. Also reads the payloads of {@link VardeTask} methods.
 */
final class HandlerHints implements BeanRegistrationAotProcessor {

    @Override
    public @Nullable BeanRegistrationAotContribution processAheadOfTime(RegisteredBean bean) {
        Class<?>[] payloads = Stream.concat(Stream.of(payloadsOf(bean.getBeanType())), Stream.of(taskMethodPayloads(bean.getBeanClass())))
            .distinct().toArray(Class<?>[]::new);
        return payloads.length == 0 ? null : (context, _) -> register(context.getRuntimeHints(), payloads);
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

    static void register(RuntimeHints hints, Class<?>... payloads) {
        new BindingReflectionHintsRegistrar().registerReflectionHints(hints.reflection(), payloads);
    }

    static Class<?>[] payloadsOf(ResolvableType type) {
        Set<Class<?>> payloads = new LinkedHashSet<>();
        for (ResolvableType payload : type.as(TopicSpec.class).getGenerics()) {
            collect(payload, payloads);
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
