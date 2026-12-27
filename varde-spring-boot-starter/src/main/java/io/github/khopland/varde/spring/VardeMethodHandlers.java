package io.github.khopland.varde.spring;

import java.lang.annotation.Annotation;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.extension.InternalTopic;

import org.jspecify.annotations.Nullable;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.context.EmbeddedValueResolverAware;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;
import org.springframework.util.StringValueResolver;

/**
 * Finds the {@link VardeScheduled} methods of beans as they are made, and turns them into handlers
 * that {@link VardeAutoConfiguration} registers on {@link Varde} together with the handler beans.
 */
final class VardeMethodHandlers implements BeanPostProcessor, BeanFactoryAware, EmbeddedValueResolverAware {

    static final String SCHEDULED_TOPIC_PREFIX = "scheduled.";
    private static final String SCHEDULER = "io.github.khopland.varde.recurring.VardeScheduler";
    private static final Pattern WORD = Pattern.compile("(?<=[\\p{Ll}\\d])(?=\\p{Lu})|(?<=\\p{Lu})(?=\\p{Lu}\\p{Ll})|[_$]+");
    private static final List<Class<? extends Annotation>> ANNOTATIONS = List.of(VardeScheduled.class);

    /** A {@link VardeScheduled} method, without the types of {@code varde-recurring}, which may be missing. */
    record ScheduledMethod(String method, String name, String topicName, @Nullable String cron, @Nullable Duration interval, ZoneId zone) {}

    private final Set<Class<?>> plain = ConcurrentHashMap.newKeySet();
    private final List<InternalTopic<Void>> scheduledTopics = new CopyOnWriteArrayList<>();
    private final List<ScheduledMethod> schedules = new CopyOnWriteArrayList<>();
    private volatile boolean registered;
    private @Nullable StringValueResolver values;
    private @Nullable BeanFactory beans;

    @Override
    public void setBeanFactory(BeanFactory beanFactory) {
        this.beans = beanFactory;
    }

    @Override
    public void setEmbeddedValueResolver(StringValueResolver resolver) {
        this.values = resolver;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        Class<?> type = AopUtils.getTargetClass(bean);
        if (plain.contains(type) || !AnnotationUtils.isCandidateClass(type, ANNOTATIONS)) {
            return bean;
        }
        Map<Method, VardeScheduled> scheduled = MethodIntrospector.selectMethods(type,
            (MethodIntrospector.MetadataLookup<VardeScheduled>) m -> AnnotatedElementUtils.findMergedAnnotation(m, VardeScheduled.class));
        if (scheduled.isEmpty()) {
            plain.add(type);
            return bean;
        }
        if (registered) {
            throw new VardeSetupException(Diagnostic.error("VRD-E307",
                    "bean \"" + beanName + "\" was initialized after Varde registered its handlers")
                .location(Diagnostic.Location.Kind.SOURCE, type.getName(), "bean: " + beanName)
                .note("Beans with @VardeScheduled methods must be created before Varde starts so their handlers can run.")
                .fix("Make bean \"" + beanName + "\" a standard singleton bean (not prototype/request scoped)")
                .doc("docs/tasks.md#recurring-schedules-varde-recurring")
                .build());
        }
        for (Map.Entry<Method, VardeScheduled> entry : scheduled.entrySet()) {
            addSchedule(bean, type, entry.getKey(), entry.getValue());
        }
        return bean;
    }

    /** Registers what was found so far on {@code varde}; later beans with such methods fail. */
    void registerOn(Varde varde) {
        makeLazyBeans(beans, ANNOTATIONS);
        registered = true;
        Map<String, String> methods = new HashMap<>();
        for (ScheduledMethod schedule : schedules) {
            String other = methods.putIfAbsent(schedule.name(), schedule.method());
            if (other != null) {
                throw new VardeSetupException(Diagnostic.error("VRD-E304",
                        "duplicate @VardeScheduled name \"" + schedule.name() + "\"")
                    .location(Diagnostic.Location.Kind.SOURCE, schedule.method())
                    .comparison("schedule name", "first method", other, "second method", schedule.method())
                    .fix("Set a distinct name on one of the @VardeScheduled methods",
                        "@VardeScheduled(name = \"" + schedule.name() + "-2\", ...)", "java")
                    .doc("docs/tasks.md#recurring-schedules-varde-recurring")
                    .build());
            }
        }
        if (!schedules.isEmpty() && !ClassUtils.isPresent(SCHEDULER, VardeMethodHandlers.class.getClassLoader())) {
            throw new VardeSetupException(Diagnostic.error("VRD-E308",
                    "@VardeScheduled methods require varde-recurring on the classpath")
                .location(Diagnostic.Location.Kind.SOURCE,
                    schedules.stream().map(ScheduledMethod::name).toList().toString())
                .fix("Add the varde-recurring dependency to your build",
                    "io.github.khopland.varde:varde-recurring", null)
                .doc("docs/tasks.md#recurring-schedules-varde-recurring")
                .build());
        }
        scheduledTopics.forEach(varde::registerInternal);
    }

    /** Makes the lazy singletons that have such methods, as nothing else may ever ask for them. */
    static void makeLazyBeans(@Nullable BeanFactory beans, List<Class<? extends Annotation>> annotations) {
        if (!(beans instanceof ConfigurableListableBeanFactory factory)) {
            return;
        }
        for (String name : factory.getBeanDefinitionNames()) {
            BeanDefinition definition = factory.getMergedBeanDefinition(name);
            if (definition.isAbstract() || !definition.isSingleton() || !definition.isLazyInit() || factory.containsSingleton(name)) {
                continue;
            }
            Class<?> type = factory.getType(name, false);
            if (type != null && hasMethods(ClassUtils.getUserClass(type), annotations)) {
                factory.getBean(name);
            }
        }
    }

    private static boolean hasMethods(Class<?> type, List<Class<? extends Annotation>> annotations) {
        return AnnotationUtils.isCandidateClass(type, annotations) && !MethodIntrospector.selectMethods(type,
            (ReflectionUtils.MethodFilter) method -> annotations.stream()
                .anyMatch(annotation -> AnnotatedElementUtils.hasAnnotation(method, annotation))).isEmpty();
    }

    List<ScheduledMethod> schedules() {
        return List.copyOf(schedules);
    }

    private void addSchedule(Object bean, Class<?> type, Method method, VardeScheduled annotation) {
        String name = resolve(annotation.name());
        if (name.isEmpty()) {
            name = kebab(ClassUtils.getUserClass(type).getSimpleName()) + "." + kebab(method.getName());
        }
        String cron = resolve(annotation.cron());
        String rate = resolve(annotation.fixedRate());
        if (cron.isEmpty() == rate.isEmpty()) {
            throw setupError(method, "needs either cron or fixedRate in @VardeScheduled", "Set exactly one of them.");
        }
        Duration interval;
        ZoneId zone;
        try {
            interval = rate.isEmpty() ? null : DurationStyle.detectAndParse(rate);
            zone = ZoneId.of(resolve(annotation.zone()));
        } catch (RuntimeException e) {
            throw new VardeSetupException("@VardeScheduled on " + describe(method) + " has a fixedRate or zone that can't be read: "
                + e.getMessage() + ".", "Write a duration such as 15m or PT15M, and a zone such as UTC or Europe/Oslo.", e);
        }
        String topicName = SCHEDULED_TOPIC_PREFIX + name;
        Invoker invoker = invoker(bean, method);
        scheduledTopics.add(InternalTopic.configured(topicName, TypeRef.of(Void.class), _ -> {}, invoker::call));
        schedules.add(new ScheduledMethod(describe(method), name, topicName, cron.isEmpty() ? null : cron, interval, zone));
    }

    private String resolve(String value) {
        StringValueResolver resolver = values;
        String resolved = resolver == null || value.isEmpty() ? value : resolver.resolveStringValue(value);
        return resolved == null ? "" : resolved.strip();
    }

    private static Invoker invoker(Object bean, Method method) {
        if (Modifier.isStatic(method.getModifiers())) {
            throw setupError(method, "is static, but has @VardeScheduled", "Make it an instance method.");
        }
        Class<?> returns = method.getReturnType();
        if (returns != void.class && returns != Void.class && !Decision.class.isAssignableFrom(returns)) {
            throw setupError(method, "returns " + returns.getSimpleName() + ", but has @VardeScheduled", "Return void or a Decision.");
        }
        Class<?>[] parameters = method.getParameterTypes();
        List<Boolean> isTask = new ArrayList<>(parameters.length);
        for (int i = 0; i < parameters.length; i++) {
            boolean taskParam = Task.class.isAssignableFrom(parameters[i]);
            isTask.add(taskParam);
            if (!taskParam) {
                throw new VardeSetupException(Diagnostic.error("VRD-E304",
                        "@VardeScheduled method takes a " + parameters[i].getSimpleName() + ", but scheduled tasks have no payload")
                    .location(Diagnostic.Location.Kind.SOURCE, describeSignature(method))
                    .comparison("parameter[" + i + "]", "method", parameters[i].getName(), "expected", "none or Task<Void>")
                    .fix("Remove the payload parameter or accept Task<Void>",
                        "@VardeScheduled\nvoid " + method.getName() + "() { ... }", "java")
                    .doc("docs/tasks.md#recurring-schedules-varde-recurring")
                    .build());
            }
        }
        if (parameters.length > 1) {
            throw setupError(method, "takes more than one Task", "Take at most one Task parameter.");
        }
        Method invocable = AopUtils.selectInvocableMethod(method, bean.getClass());
        ReflectionUtils.makeAccessible(invocable);
        return new Invoker(bean, invocable, List.copyOf(isTask));
    }

    private record Invoker(Object bean, Method method, List<Boolean> isTask) {
        Decision call(Task<?> task) throws Exception {
            @Nullable Object[] arguments = new Object[isTask.size()];
            for (int i = 0; i < arguments.length; i++) {
                arguments[i] = isTask.get(i) ? task : task.payload();
            }
            Object result;
            try {
                result = method.invoke(bean, arguments);
            } catch (InvocationTargetException e) {
                Throwable cause = e.getCause();
                if (cause instanceof Exception exception) {
                    throw exception;
                }
                if (cause instanceof Error error) {
                    throw error;
                }
                throw e;
            }
            return result instanceof Decision decision ? decision : Decision.success();
        }
    }

    private static String kebab(String name) {
        String words = WORD.matcher(name).replaceAll("-");
        return (words.startsWith("-") ? words.substring(1) : words).toLowerCase(Locale.ROOT);
    }

    static String describe(Method method) {
        return ClassUtils.getUserClass(method.getDeclaringClass()).getSimpleName() + "." + method.getName();
    }

    static String describeSignature(Method method) {
        StringBuilder params = new StringBuilder();
        Class<?>[] types = method.getParameterTypes();
        for (int i = 0; i < types.length; i++) {
            if (i > 0) {
                params.append(", ");
            }
            params.append(types[i].getSimpleName());
        }
        return ClassUtils.getUserClass(method.getDeclaringClass()).getName() + "." + method.getName() + "(" + params + ")";
    }

    static VardeSetupException setupError(Method method, String problem, String action) {
        return new VardeSetupException(Diagnostic.error("VRD-E304", describe(method) + " " + problem)
            .location(Diagnostic.Location.Kind.SOURCE, describeSignature(method))
            .fix(action)
            .doc("docs/tasks.md#recurring-schedules-varde-recurring")
            .build());
    }
}
