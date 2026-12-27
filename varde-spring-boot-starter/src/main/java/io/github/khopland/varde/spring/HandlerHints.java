package io.github.khopland.varde.spring;

import java.util.LinkedHashSet;
import java.util.Set;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.TopicHandler;

import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.BindingReflectionHintsRegistrar;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.beans.factory.aot.BeanRegistrationAotContribution;
import org.springframework.beans.factory.aot.BeanRegistrationAotProcessor;
import org.springframework.beans.factory.support.RegisteredBean;
import org.springframework.core.ResolvableType;

/**
 * Lets a native image read and write what the handlers take, as far as the types of their beans tell.
 * What only a method body mentions, such as the result of a {@code task.once} step, is up to the application, with
 * {@code @RegisterReflectionForBinding}.
 */
final class HandlerHints implements BeanRegistrationAotProcessor {

    @Override
    public @Nullable BeanRegistrationAotContribution processAheadOfTime(RegisteredBean bean) {
        Class<?>[] payloads = payloadsOf(bean.getBeanType());
        return payloads.length == 0 ? null : (context, _) -> register(context.getRuntimeHints(), payloads);
    }

    static void register(RuntimeHints hints, Class<?>... payloads) {
        new BindingReflectionHintsRegistrar().registerReflectionHints(hints.reflection(), payloads);
    }

    static Class<?>[] payloadsOf(ResolvableType type) {
        Set<Class<?>> payloads = new LinkedHashSet<>();
        for (ResolvableType payload : type.as(TopicHandler.class).getGenerics()) {
            collect(payload, payloads);
        }
        for (ResolvableType payload : type.as(BatchTopicHandler.class).getGenerics()) {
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
