package io.github.khopland.varde.spring;

import java.lang.annotation.Annotation;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.Locale;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.SpecResolver;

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
import org.springframework.core.ResolvableType;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;
import org.springframework.util.StringValueResolver;

/**
 * Finds the {@link VardeTask} and {@link VardeScheduled} methods of beans as they are made, and turns them into handlers
 * that {@link VardeAutoConfiguration} registers on {@link Varde} together with the handler beans.
 */
final class VardeMethodHandlers implements BeanPostProcessor, BeanFactoryAware, EmbeddedValueResolverAware {

    static final String SCHEDULED_TOPIC_PREFIX = "scheduled.";
    private static final String SCHEDULER = "io.github.khopland.varde.recurring.VardeScheduler";
    private static final Pattern WORD = Pattern.compile("(?<=[\\p{Ll}\\d])(?=\\p{Lu})|(?<=\\p{Lu})(?=\\p{Lu}\\p{Ll})|[_$]+");
    private static final List<Class<? extends Annotation>> ANNOTATIONS =
        List.of(VardeTask.class, VardeScheduled.class);

    /** A {@link VardeScheduled} method, without the types of {@code varde-recurring}, which may be missing. */
    record ScheduledMethod(String method, String name, String topicName, @Nullable String cron, @Nullable Duration interval, ZoneId zone) {}

    private final Set<Class<?>> plain = ConcurrentHashMap.newKeySet();
    private final List<InternalTopic<?>> taskTopics = new CopyOnWriteArrayList<>();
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
        Map<Method, VardeTask> tasks = MethodIntrospector.selectMethods(type,
            (MethodIntrospector.MetadataLookup<VardeTask>) m -> AnnotatedElementUtils.findMergedAnnotation(m, VardeTask.class));
        Map<Method, VardeScheduled> scheduled = MethodIntrospector.selectMethods(type,
            (MethodIntrospector.MetadataLookup<VardeScheduled>) m -> AnnotatedElementUtils.findMergedAnnotation(m, VardeScheduled.class));
        if (tasks.isEmpty() && scheduled.isEmpty()) {
            plain.add(type);
            return bean;
        }
        if (registered) {
            throw new VardeSetupException(Diagnostic.error("VRD-E307",
                    "bean \"" + beanName + "\" was initialized after Varde registered its handlers")
                .location(Diagnostic.Location.Kind.SOURCE, type.getName(), "bean: " + beanName)
                .note("Beans with @VardeTask or @VardeScheduled methods must be created before Varde starts so their handlers can run.")
                .fix("Make bean \"" + beanName + "\" a standard singleton bean (not prototype/request scoped)")
                .doc("docs/tasks.md#handlers")
                .build());
        }
        for (Map.Entry<Method, VardeTask> entry : tasks.entrySet()) {
            if (scheduled.containsKey(entry.getKey())) {
                throw setupError(entry.getKey(), "has both @VardeTask and @VardeScheduled", "Keep one of them.");
            }
            taskTopics.add(taskTopic(bean, entry.getKey(), entry.getValue()));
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
        taskTopics.forEach(varde::registerInternal);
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

    @SuppressWarnings({"unchecked", "rawtypes"})
    private InternalTopic<?> taskTopic(Object bean, Method method, VardeTask annotation) {
        boolean hasSpec = annotation.value() != VardeTask.NoSpec.class;
        String explicitName = resolve(annotation.name());
        VardeName vardeName = AnnotatedElementUtils.findMergedAnnotation(method, VardeName.class);
        String annotatedName = vardeName != null ? resolve(vardeName.value()) : "";

        if (hasSpec && (!explicitName.isEmpty() || !annotatedName.isEmpty())) {
            throw setupError(method, "sets both a TopicSpec and a topic name",
                "Use either @VardeTask(MyTopic.class) or @VardeTask(name = \"...\"), not both.");
        }
        if (!explicitName.isEmpty() && !annotatedName.isEmpty() && !explicitName.equals(annotatedName)) {
            throw setupError(method, "sets conflicting topic names in @VardeTask(name = ...) and @VardeName",
                "Keep one of them.");
        }
        if (!hasSpec && explicitName.isEmpty() && annotatedName.isEmpty()) {
            throw setupError(method, "has @VardeTask without a topic name or TopicSpec",
                "Set @VardeTask(name = \"...\"), add @VardeName(\"...\"), or pass a TopicSpec interface.");
        }

        Consumer<TopicOptions.Builder> options = optionsConfigurer(method, annotation);
        if (hasSpec) {
            SpecResolver.TopicDescriptor<?> desc = resolveTopicSpec(method, annotation.value());
            Class<?> payload = ResolvableType.forType(desc.payloadType().type()).toClass();
            Invoker invoker = invoker(bean, method, payload, "@VardeTask(" + annotation.value().getSimpleName() + ")");
            return InternalTopic.configured(desc.name(), (TypeRef) desc.payloadType(), options, (TaskHandler) invoker::call);
        }

        String topicName = !explicitName.isEmpty() ? explicitName : annotatedName;
        try {
            SpecResolver.requireName(topicName, describe(method));
        } catch (IllegalArgumentException e) {
            throw new VardeSetupException(Diagnostic.error("VRD-E304",
                    "@VardeTask on " + describe(method) + " has an invalid topic name \"" + topicName + "\"")
                .location(Diagnostic.Location.Kind.SOURCE, describeSignature(method))
                .summary(e.getMessage())
                .fix("Use letters, digits, and . _ : / - starting with a letter or digit",
                    "@VardeTask(name = \"welcome-email\")", "java")
                .doc("docs/tasks.md#handlers")
                .build(), e);
        }

        InferredMethod inferred = inferMethod(bean, method, "@VardeTask(name = \"" + topicName + "\")");
        return InternalTopic.configured(topicName, (TypeRef) inferred.payloadType(), options, (TaskHandler) inferred.invoker()::call);
    }

    private Consumer<TopicOptions.Builder> optionsConfigurer(Method method, VardeTask annotation) {
        Ordering ordering = singleOption(method, "ordering", annotation.ordering());
        LaneBlocking laneBlocking = singleOption(method, "laneBlocking", annotation.laneBlocking());
        Boolean replaceable = singleBoolean(method, "replaceable", annotation.replaceable());
        int concurrency = annotation.concurrency();
        int clusterConcurrency = annotation.clusterConcurrency();
        int batchSize = annotation.batchSize();
        int maxConcurrencyPerKey = annotation.maxConcurrencyPerKey();
        int maxAttempts = annotation.maxAttempts();
        int settingsVersion = annotation.settingsVersion();
        String rawTimeout = resolve(annotation.executionTimeout());
        Duration executionTimeout = null;
        if (!rawTimeout.isEmpty()) {
            try {
                executionTimeout = DurationStyle.detectAndParse(rawTimeout);
            } catch (RuntimeException e) {
                throw new VardeSetupException("@VardeTask on " + describe(method)
                    + " has an executionTimeout that can't be read: " + e.getMessage() + ".",
                    "Write a duration such as 30s, 2m, or PT2M.", e);
            }
        }
        Duration parsedTimeout = executionTimeout;
        Consumer<TopicOptions.Builder> configurer = builder -> {
            try {
                if (ordering != null) {
                    builder.ordering(ordering);
                }
                if (laneBlocking != null) {
                    builder.laneBlocking(laneBlocking);
                }
                if (concurrency != -1) {
                    builder.concurrency(concurrency);
                }
                if (clusterConcurrency != -1) {
                    builder.clusterConcurrency(clusterConcurrency);
                }
                if (batchSize != -1) {
                    builder.batchSize(batchSize);
                }
                if (maxConcurrencyPerKey != -1) {
                    builder.maxConcurrencyPerKey(maxConcurrencyPerKey);
                }
                if (maxAttempts != -1) {
                    builder.retryPolicy(RetryPolicy.standard().attempts(maxAttempts));
                }
                if (replaceable != null) {
                    builder.replaceable(replaceable);
                }
                if (parsedTimeout != null) {
                    builder.executionTimeout(parsedTimeout);
                }
                if (settingsVersion != -1) {
                    builder.settingsVersion(settingsVersion);
                }
            } catch (IllegalArgumentException e) {
                throw setupError(method, "has invalid @VardeTask option: " + e.getMessage(),
                    "Check the @VardeTask attributes on " + describe(method) + ".");
            }
        };
        // Validate individual attribute values eagerly; only validate cross-field combinations when
        // ordering was set explicitly (otherwise varde.defaults.ordering may satisfy them at start()).
        TopicOptions.Builder probe = TopicOptions.builder();
        configurer.accept(probe);
        if (ordering != null) {
            try {
                probe.build();
            } catch (IllegalArgumentException e) {
                throw setupError(method, "has invalid @VardeTask option combination: " + e.getMessage(),
                    "Check the @VardeTask attributes on " + describe(method) + ".");
            }
        }
        return configurer;
    }

    private static <E> @Nullable E singleOption(Method method, String attribute, E[] values) {
        if (values.length > 1) {
            throw setupError(method, "sets more than one value for @VardeTask(" + attribute + ")",
                "Provide at most one value for " + attribute + ".");
        }
        return values.length == 1 ? values[0] : null;
    }

    private static @Nullable Boolean singleBoolean(Method method, String attribute, boolean[] values) {
        if (values.length > 1) {
            throw setupError(method, "sets more than one value for @VardeTask(" + attribute + ")",
                "Provide at most one value for " + attribute + ".");
        }
        return values.length == 1 ? values[0] : null;
    }

    private record InferredMethod(TypeRef<?> payloadType, Invoker invoker) {}

    private static InferredMethod inferMethod(Object bean, Method method, String what) {
        checkMethodModifiersAndReturn(method, what);
        Class<?>[] parameters = method.getParameterTypes();
        Type[] genericParameters = method.getGenericParameterTypes();
        List<Boolean> isTask = new ArrayList<>(parameters.length);
        int payloadIndex = -1;
        int taskIndex = -1;
        int payloads = 0;
        int tasks = 0;
        for (int i = 0; i < parameters.length; i++) {
            boolean taskParam = Task.class.isAssignableFrom(parameters[i]);
            isTask.add(taskParam);
            if (taskParam) {
                tasks++;
                taskIndex = i;
            } else {
                payloads++;
                payloadIndex = i;
            }
        }
        if (payloads > 1 || tasks > 1) {
            throw setupError(method, "takes more than one payload or task", "Take at most the payload and the Task.");
        }

        TypeRef<?> payloadType;
        if (payloadIndex >= 0) {
            Type rawOrGeneric = genericParameters[payloadIndex];
            if (rawOrGeneric instanceof Class<?> cls && cls.isPrimitive()) {
                rawOrGeneric = ClassUtils.resolvePrimitiveIfNecessary(cls);
            }
            payloadType = TypeRef.ofType(rawOrGeneric);
            if (taskIndex >= 0) {
                ResolvableType taskArg = ResolvableType.forMethodParameter(method, taskIndex).as(Task.class).getGeneric(0);
                Class<?> taskPayloadClass = taskArg.resolve();
                Class<?> paramClass = ClassUtils.resolvePrimitiveIfNecessary(parameters[payloadIndex]);
                if (taskPayloadClass != null && taskPayloadClass != Object.class
                        && !ClassUtils.isAssignable(taskPayloadClass, paramClass)) {
                    throw setupError(method,
                        "takes Task<" + taskPayloadClass.getSimpleName() + "> and " + paramClass.getSimpleName()
                            + ", which do not match",
                        "Use matching payload types for both parameters.");
                }
            }
        } else if (taskIndex >= 0) {
            ResolvableType taskArg = ResolvableType.forMethodParameter(method, taskIndex).as(Task.class).getGeneric(0);
            Type argType = taskArg.getType();
            if (taskArg.equals(ResolvableType.NONE) || argType instanceof WildcardType || argType instanceof TypeVariable<?>) {
                payloadType = TypeRef.of(Void.class);
            } else {
                payloadType = TypeRef.ofType(argType);
            }
        } else {
            payloadType = TypeRef.of(Void.class);
        }

        Method invocable = AopUtils.selectInvocableMethod(method, bean.getClass());
        ReflectionUtils.makeAccessible(invocable);
        return new InferredMethod(payloadType, new Invoker(bean, invocable, List.copyOf(isTask)));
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
        Invoker invoker = invoker(bean, method, null, "@VardeScheduled");
        scheduledTopics.add(InternalTopic.configured(topicName, TypeRef.of(Void.class), _ -> {}, invoker::call));
        schedules.add(new ScheduledMethod(describe(method), name, topicName, cron.isEmpty() ? null : cron, interval, zone));
    }

    private String resolve(String value) {
        StringValueResolver resolver = values;
        String resolved = resolver == null || value.isEmpty() ? value : resolver.resolveStringValue(value);
        return resolved == null ? "" : resolved.strip();
    }

    /** Resolves a TopicSpec class, failing with a rich setup diagnostic if invalid. */
    private static SpecResolver.TopicDescriptor<?> resolveTopicSpec(Method method, Class<? extends TopicSpec<?>> topic) {
        try {
            return SpecResolver.resolveTopicRaw(topic);
        } catch (IllegalArgumentException e) {
            throw new VardeSetupException(Diagnostic.error("VRD-E303",
                    "@VardeTask on " + describe(method) + " references invalid TopicSpec " + topic.getSimpleName())
                .location(Diagnostic.Location.Kind.SOURCE, describeSignature(method))
                .summary(e.getMessage())
                .fix("Reference a concrete interface extending TopicSpec<Payload>",
                    "public interface MyTopic extends TopicSpec<MyPayload> {}\n\n@VardeTask(MyTopic.class)\nvoid handle(MyPayload payload) { ... }",
                    "java")
                .doc("docs/tasks.md#handlers")
                .build(), e);
        }
    }

    private static void checkMethodModifiersAndReturn(Method method, String what) {
        if (Modifier.isStatic(method.getModifiers())) {
            throw setupError(method, "is static, but has " + what, "Make it an instance method.");
        }
        Class<?> returns = method.getReturnType();
        if (returns != void.class && returns != Void.class && !Decision.class.isAssignableFrom(returns)) {
            throw setupError(method, "returns " + returns.getSimpleName() + ", but has " + what, "Return void or a Decision.");
        }
    }

    /**
     * Works out what to pass to {@code method}: the task where it takes a {@link Task}, and the payload elsewhere, which is
     * not allowed when {@code payload} is null.
     */
    private static Invoker invoker(Object bean, Method method, @Nullable Class<?> payload, String what) {
        checkMethodModifiersAndReturn(method, what);
        Class<?>[] parameters = method.getParameterTypes();
        List<Boolean> isTask = new ArrayList<>(parameters.length);
        int payloads = 0;
        for (int i = 0; i < parameters.length; i++) {
            isTask.add(Task.class.isAssignableFrom(parameters[i]));
            if (isTask.get(i)) {
                continue;
            }
            payloads++;
            if (payload == null) {
                throw new VardeSetupException(Diagnostic.error("VRD-E304",
                        what + " method takes a " + parameters[i].getSimpleName() + ", but scheduled tasks have no payload")
                    .location(Diagnostic.Location.Kind.SOURCE, describeSignature(method))
                    .comparison("parameter[" + i + "]", "method", parameters[i].getName(), "expected", "none or Task<Void>")
                    .fix("Remove the payload parameter or accept Task<Void>",
                        what + "\nvoid " + method.getName() + "() { ... }", "java")
                    .doc("docs/tasks.md#recurring-schedules-varde-recurring")
                    .build());
            }
            if (!ClassUtils.isAssignable(parameters[i], payload)) {
                throw new VardeSetupException(Diagnostic.error("VRD-E304",
                        what + " method parameter does not match topic payload type")
                    .location(Diagnostic.Location.Kind.SOURCE, describeSignature(method))
                    .comparison("parameter[" + i + "]", what + " method", parameters[i].getName(),
                        "TopicSpec payload", payload.getName())
                    .note("@VardeTask methods may accept the topic's payload type, Task<" + payload.getSimpleName()
                        + ">, both (in either order), or no parameters.")
                    .fix("Change the parameter type to match " + payload.getSimpleName(),
                        what + "\nvoid " + method.getName() + "(" + payload.getSimpleName() + " payload) { ... }", "java")
                    .doc("docs/tasks.md#handlers")
                    .build());
            }
        }
        if (payloads > 1 || parameters.length - payloads > 1) {
            throw setupError(method, "takes more than one payload or task", "Take at most the payload and the Task.");
        }
        Method invocable = AopUtils.selectInvocableMethod(method, bean.getClass());
        ReflectionUtils.makeAccessible(invocable);
        return new Invoker(bean, invocable, List.copyOf(isTask));
    }

    /** Calls {@code method}, passing the task where {@code isTask} is true and the payload elsewhere. */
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
            .doc("docs/tasks.md#handlers")
            .build());
    }
}
