package io.github.khopland.varde.quarkus.runtime;

import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.VardeSetupException;

import jakarta.enterprise.invoke.Invoker;
import org.jspecify.annotations.Nullable;

/**
 * A method of a bean that the build found.
 *
 * @param declaring  the class that has the method, which may be a superclass of the bean's
 * @param parameters the names of the parameter types
 * @param invoker    the class that the build made to call it
 */
public record HandlerMethod(String declaring, String name, List<String> parameters, String invoker) {

    /** Such as {@code Emails.sendWelcome}. */
    public String label() {
        return simple(declaring) + "." + name;
    }

    /** Such as {@code com.example.Emails.sendWelcome(Signup)}. */
    public String signature() {
        return declaring + "." + name + parameters.stream().map(HandlerMethod::simple).collect(Collectors.joining(", ", "(", ")"));
    }

    private static String simple(String type) {
        return type.substring(Math.max(type.lastIndexOf('.'), type.lastIndexOf('$')) + 1);
    }

    /** What to throw if the method can't be a handler. */
    public VardeSetupException error(String problem, String action) {
        return error("VRD-E304", problem, action, "docs/tasks.md#handlers", null);
    }

    /** What to throw if the method can't be a handler. */
    public VardeSetupException error(String code, String problem, String action, String doc, @Nullable Throwable cause) {
        return new VardeSetupException(Diagnostic.error(code, label() + " " + problem)
            .location(Diagnostic.Location.Kind.SOURCE, signature()).fix(action).doc(doc).build(), cause);
    }

    /** Only while the application starts to be built, so a native image needs to know nothing about the method. */
    Method reflect() {
        try {
            for (Method method : loader().loadClass(declaring).getDeclaredMethods()) {
                if (method.getName().equals(name)
                    && Arrays.stream(method.getParameterTypes()).map(Class::getName).toList().equals(parameters)) {
                    return method;
                }
            }
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(e);
        }
        throw new IllegalStateException("No method " + signature());
    }

    @SuppressWarnings("unchecked")
    Invoker<Object, @Nullable Object> newInvoker() {
        try {
            return (Invoker<Object, @Nullable Object>) loader().loadClass(invoker).getDeclaredConstructor().newInstance();
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    Class<?> load(String type) {
        try {
            return loader().loadClass(type);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(e);
        }
    }

    private static ClassLoader loader() {
        return Thread.currentThread().getContextClassLoader();
    }

    static Type boxed(Type type) {
        return type instanceof Class<?> c ? MethodType.methodType(c).wrap().returnType() : type;
    }

    /** The class of a type, or null for a type variable and the like. */
    static @Nullable Class<?> raw(Type type) {
        return switch (type) {
            case Class<?> c -> c;
            case ParameterizedType p -> raw(p.getRawType());
            default -> null;
        };
    }

    /** Whether nothing says what the type is. */
    static boolean isOpen(Type type) {
        return type instanceof TypeVariable<?> || type instanceof WildcardType;
    }
}
