package io.github.khopland.varde.flow;

import java.lang.reflect.InaccessibleObjectException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.jspecify.annotations.Nullable;

/**
 * JDK dynamic proxy behind {@link Checkpoints#use(Object)} and {@link Flow#use(Object)}: every interface method call
 * is a step named {@code "Interface.method"} whose result is stored and replayed with the method's generic return
 * type.
 */
final class StepProxy implements InvocationHandler {

    private final StepRunner session;
    private final Object target;
    private final List<Class<?>> interfaces;

    private StepProxy(StepRunner session, Object target, List<Class<?>> interfaces) {
        this.session = session;
        this.target = target;
        this.interfaces = interfaces;
    }

    static Object create(StepRunner session, Object target) {
        Set<Class<?>> all = new LinkedHashSet<>();
        for (Class<?> c = target.getClass(); c != null; c = c.getSuperclass()) {
            collectInterfaces(c, all);
        }
        if (all.isEmpty()) {
            String use = session.useName();
            throw new IllegalArgumentException(use + "(...) needs an object that implements an interface; "
                + target.getClass().getName() + " implements none. Use a lambda step for it instead.");
        }
        List<Class<?>> interfaces = List.copyOf(all);
        ClassLoader loader = target.getClass().getClassLoader();
        if (loader == null) {
            loader = StepProxy.class.getClassLoader();
        }
        return Proxy.newProxyInstance(loader, interfaces.toArray(Class<?>[]::new),
            new StepProxy(session, target, interfaces));
    }

    private static void collectInterfaces(Class<?> type, Set<Class<?>> out) {
        for (Class<?> i : type.getInterfaces()) {
            if (out.add(i)) {
                collectInterfaces(i, out);
            }
        }
    }

    @SuppressWarnings("ReferenceEquality") // a proxy is equal only to itself
    @Override
    public @Nullable Object invoke(Object proxy, Method method, @Nullable Object @Nullable [] args) throws Throwable {
        if (method.getDeclaringClass() == Object.class) {
            return switch (method.getName()) {
                case "equals" -> args != null && args.length == 1 && proxy == args[0];
                case "hashCode" -> System.identityHashCode(proxy);
                case "toString" -> "Checkpointed[" + target + "]";
                default -> invokeTarget(method, args);
            };
        }
        String name = method.getDeclaringClass().getSimpleName() + "." + method.getName();
        if (method.getReturnType() == void.class) {
            session.runStep(name, CheckpointValues.Declared.NONE, true, _ -> invokeChecked(method, args));
            return null;
        }
        CheckpointValues.Declared declared = CheckpointValues.Declared.ofReturnType(returnType(method));
        return session.runStep(name, declared, false, _ -> invokeChecked(method, args));
    }

    /** The method's generic return type, with type variables of generic super-interfaces resolved where possible. */
    private Type returnType(Method method) {
        Type type = method.getGenericReturnType();
        if (type instanceof TypeVariable<?> variable && variable.getGenericDeclaration() instanceof Class<?> owner) {
            for (Class<?> iface : interfaces) {
                Type bound = resolve(iface, owner, variable, new ArrayList<>());
                if (bound != null) {
                    return bound;
                }
            }
        }
        return type;
    }

    /** Finds what {@code variable} (declared by {@code owner}) is bound to in {@code from}'s supertypes. */
    private static @Nullable Type resolve(Class<?> from, Class<?> owner, TypeVariable<?> variable, List<Class<?>> seen) {
        if (seen.contains(from)) {
            return null;
        }
        seen.add(from);
        for (Type sup : from.getGenericInterfaces()) {
            if (sup instanceof ParameterizedType p && p.getRawType() == owner) {
                TypeVariable<?>[] params = owner.getTypeParameters();
                for (int i = 0; i < params.length; i++) {
                    if (params[i].equals(variable)) {
                        Type arg = p.getActualTypeArguments()[i];
                        return CheckpointValues.isConcrete(arg) ? arg : null;
                    }
                }
            }
            Class<?> raw = CheckpointValues.rawClass(sup);
            Type nested = resolve(raw, owner, variable, seen);
            if (nested != null) {
                return nested;
            }
        }
        return null;
    }

    private @Nullable Object invokeChecked(Method method, @Nullable Object @Nullable [] args) throws Exception {
        try {
            return invokeTarget(method, args);
        } catch (Exception | Error e) {
            throw e;
        } catch (Throwable t) {
            throw new IllegalStateException(t);
        }
    }

    private @Nullable Object invokeTarget(Method method, @Nullable Object @Nullable [] args) throws Throwable {
        try {
            if (!method.canAccess(target)) {
                method.setAccessible(true);
            }
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            throw cause != null ? cause : e;
        } catch (InaccessibleObjectException e) {
            throw new IllegalArgumentException(session.useName() + "(...) cannot call " + method + ": " + e.getMessage(), e);
        }
    }
}
