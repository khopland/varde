package io.github.khopland.varde.spring;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.workflow.Flow;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowSpec;

import org.jspecify.annotations.Nullable;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.ResolvableType;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.annotation.AnnotationAttributes;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;

/** Finds the {@link VardeWorkflow} methods of beans as they are made, and turns them into workflows. */
final class VardeWorkflowMethods implements BeanPostProcessor, BeanFactoryAware {

    private static final String TRANSACTIONAL = "org.springframework.transaction.annotation.Transactional";
    /** The propagations with which a method opens no transaction of its own. */
    private static final Set<String> WITHOUT_TRANSACTION = Set.of("NOT_SUPPORTED", "NEVER", "SUPPORTS");

    private final Set<Class<?>> plain = ConcurrentHashMap.newKeySet();
    private final List<WorkflowHandler<?, ?>> handlers = new CopyOnWriteArrayList<>();
    private volatile boolean registered;
    private @Nullable BeanFactory beans;

    @Override
    public void setBeanFactory(BeanFactory beanFactory) {
        this.beans = beanFactory;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        Class<?> type = AopUtils.getTargetClass(bean);
        if (plain.contains(type) || !AnnotationUtils.isCandidateClass(type, VardeWorkflow.class)) {
            return bean;
        }
        Map<Method, VardeWorkflow> methods = methodsOf(type);
        if (methods.isEmpty()) {
            plain.add(type);
            return bean;
        }
        if (registered) {
            throw new VardeSetupException(Diagnostic.error("VRD-E307",
                    "bean \"" + beanName + "\" was initialized after Varde registered its workflows")
                .location(Diagnostic.Location.Kind.SOURCE, type.getName(), "bean: " + beanName)
                .fix("Make bean \"" + beanName + "\" a singleton so Varde can register its @VardeWorkflow methods at startup")
                .doc("docs/workflows.md#workflows-as-plain-methods")
                .build());
        }
        methods.forEach((method, annotation) -> handlers.add(handler(bean, type, method, annotation)));
        return bean;
    }

    static Map<Method, VardeWorkflow> methodsOf(Class<?> type) {
        return MethodIntrospector.selectMethods(type,
            (MethodIntrospector.MetadataLookup<VardeWorkflow>) m -> AnnotatedElementUtils.findMergedAnnotation(m, VardeWorkflow.class));
    }

    /** Registers what was found; later beans with such methods fail. */
    void registerOn(VardeWorkflows workflows) {
        VardeMethodHandlers.makeLazyBeans(beans, List.of(VardeWorkflow.class));
        registered = true;
        handlers.forEach(workflows::register);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static WorkflowHandler<?, ?> handler(Object bean, Class<?> type, Method method, VardeWorkflow annotation) {
        if (Modifier.isStatic(method.getModifiers())) {
            throw VardeMethodHandlers.setupError(method, "is static, but has @VardeWorkflow", "Make it an instance method.");
        }
        refuseTransaction(type, method);
        int flow = -1;
        int input = -1;
        Class<?>[] parameters = method.getParameterTypes();
        for (int i = 0; i < parameters.length; i++) {
            if (parameters[i] == Flow.class && flow < 0) {
                flow = i;
            } else if (input < 0) {
                input = i;
            } else {
                throw VardeMethodHandlers.setupError(method, "takes more than a Flow and one input, but has @VardeWorkflow",
                    "Put what a run needs in one record.");
            }
        }
        if (flow < 0) {
            throw VardeMethodHandlers.setupError(method, "takes no Flow, but has @VardeWorkflow",
                "Add a Flow parameter, and do the work in its steps.");
        }
        Type takes = input < 0 ? Void.class : boxed(method.getGenericParameterTypes()[input]);
        Type returns = boxed(method.getGenericReturnType());
        Method invocable = AopUtils.selectInvocableMethod(method, bean.getClass());
        ReflectionUtils.makeAccessible(invocable);
        Workflow.Method<Object, Object> call = new Invoker(bean, invocable, flow, parameters.length)::call;
        Class<? extends WorkflowSpec<?, ?>>[] spec = annotation.spec();
        if (spec.length + (annotation.value().isBlank() ? 0 : 1) != 1) {
            throw VardeMethodHandlers.setupError(method, "needs either a name or a spec in @VardeWorkflow", "Set exactly one of them.");
        }
        if (spec.length == 0) {
            try {
                return Workflow.named(annotation.value(), (TypeRef<Object>) TypeRef.ofType(takes), (TypeRef<Object>) TypeRef.ofType(returns))
                    .method(call);
            } catch (IllegalArgumentException e) {
                throw new VardeSetupException("@VardeWorkflow on " + VardeMethodHandlers.describe(method) + ": " + e.getMessage()
                    + ".", "Give the workflow another name.", e);
            }
        }
        check(method, "takes", takes, SpecResolver.resolveTypeRef(spec[0], WorkflowSpec.class, 0), spec[0], true);
        check(method, "returns", returns, SpecResolver.resolveTypeRef(spec[0], WorkflowSpec.class, 1), spec[0], false);
        return Workflow.forSpec((Class) spec[0]).method(call);
    }

    private static Type boxed(Type type) {
        return type == void.class ? Void.class : type instanceof Class<?> c ? ClassUtils.resolvePrimitiveIfNecessary(c) : type;
    }

    /** A run may leave its input unused, and its method may return nothing only if the spec says so. */
    private static void check(Method method, String verb, Type actual, TypeRef<?> declared, Class<?> spec, boolean input) {
        ResolvableType has = ResolvableType.forType(actual);
        ResolvableType wants = ResolvableType.forType(declared.type());
        if (input ? !(actual == Void.class || has.toClass().isAssignableFrom(wants.toClass()))
                : !wants.toClass().isAssignableFrom(has.toClass())) {
            throw new VardeSetupException(Diagnostic.error("VRD-E305",
                    "@VardeWorkflow method " + verb + " " + has + ", but " + spec.getSimpleName() + " " + verb + " " + wants)
                .location(Diagnostic.Location.Kind.SOURCE, VardeMethodHandlers.describeSignature(method))
                .comparison(input ? "input" : "return type", "@VardeWorkflow method", has.toString(),
                    "WorkflowSpec (" + spec.getSimpleName() + ")", wants.toString())
                .fix("Align the method's " + (input ? "input parameter" : "return type") + " with " + spec.getSimpleName())
                .doc("docs/workflows.md#workflows-as-plain-methods")
                .build());
        }
    }

    /** A transaction around the method would hold a connection while its steps run, and undo nothing that they have done. */
    private static void refuseTransaction(Class<?> type, Method method) {
        AnnotationAttributes found = AnnotatedElementUtils.findMergedAnnotationAttributes(method, TRANSACTIONAL, false, false);
        if (found == null) {
            found = AnnotatedElementUtils.findMergedAnnotationAttributes(type, TRANSACTIONAL, false, false);
        }
        if (found != null && !WITHOUT_TRANSACTION.contains(String.valueOf(found.get("propagation")))) {
            throw new VardeSetupException(Diagnostic.error("VRD-E306",
                    "@VardeWorkflow method " + VardeMethodHandlers.describe(method) + " must not be @Transactional")
                .location(Diagnostic.Location.Kind.SOURCE, VardeMethodHandlers.describeSignature(method))
                .note("A transaction around the workflow method holds a DB connection across steps and cannot roll back completed steps.")
                .fix("Remove @Transactional (or set propagation = Propagation.NOT_SUPPORTED if on the class) and use flow.transact(...) for DB writes",
                    "@Transactional(propagation = Propagation.NOT_SUPPORTED)\n@VardeWorkflow(...)", "java")
                .doc("docs/workflows.md#workflows-as-plain-methods")
                .build());
        }
    }

    /** Calls {@code method} with the flow as argument number {@code flow}, and the input as the other one if it has two. */
    private record Invoker(Object bean, Method method, int flow, int count) {
        @Nullable Object call(@Nullable Object input, Flow given) throws Exception {
            @Nullable Object[] arguments = new Object[count];
            for (int i = 0; i < count; i++) {
                arguments[i] = i == flow ? given : input;
            }
            try {
                return method.invoke(bean, arguments);
            } catch (InvocationTargetException e) {
                switch (e.getCause()) {
                    case Exception cause -> throw cause;
                    case Error cause -> throw cause; // also what ends the method when the run must wait
                    case null, default -> throw e;
                }
            }
        }
    }
}
