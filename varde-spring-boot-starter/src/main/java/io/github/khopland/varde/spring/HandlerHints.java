package io.github.khopland.varde.spring;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.BindingReflectionHintsRegistrar;
import org.springframework.aot.hint.ReflectionHints;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.beans.factory.aot.BeanRegistrationAotContribution;
import org.springframework.beans.factory.aot.BeanRegistrationAotProcessor;
import org.springframework.beans.factory.support.RegisteredBean;
import org.springframework.core.ResolvableType;
import org.springframework.util.ClassUtils;

/**
 * Lets a native image read and write what the handlers, workflows and feeds take, as far as the types of their beans tell.
 * What only a method body mentions, such as the result of a workflow step, is up to the application, with
 * {@code @RegisterReflectionForBinding}. Also lets Varde see which methods a feed handler has.
 */
final class HandlerHints implements BeanRegistrationAotProcessor {

    private static final String FEED_HANDLER = "io.github.khopland.varde.feed.FeedHandler";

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
        Class<?>[] payloads = payloadsOf(bean.getBeanType());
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
