package io.github.khopland.varde.extension;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.KeyTopicSpec;
import io.github.khopland.varde.PipelineHandler;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.VardeSetupException;

import java.lang.reflect.GenericArrayType;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.jspecify.annotations.Nullable;

/**
 * Resolves persisted names and generic type metadata from {@link TopicSpec}, {@code WorkflowSpec},
 * {@code FeedHandler}, signal, and workflow-state classes without requiring an instance.
 *
 * <p>Resolution unwraps framework proxies (Spring CGLIB, Quarkus CDI, Micronaut), prioritizes a
 * user-defined spec sub-interface when a handler implements one (supporting producer/consumer
 * splits across services), honors {@link VardeName}, and falls back to a deterministic kebab-case
 * name derived from the class name.
 */
public final class SpecResolver {

    /** Resolved topic name and generic payload type for a {@link TopicSpec} class. */
    public record TopicDescriptor<T>(String name, TypeRef<T> payloadType) {}

    private static final Pattern SAFE_NAME = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$");

    private static final Pattern SUFFIX = Pattern.compile(
        "(?<=.)(?:(?:BatchTopic|Pipeline|KeyTopic|Topic|Workflow|Feed)?Handler|Topic|Workflow|Feed)$");

    /** Where a word starts: {@code orderPaid}, {@code v2Orders}, {@code HTTPServer}. */
    private static final Pattern WORD = Pattern.compile("(?<=[\\p{Ll}\\d])(?=\\p{Lu})|(?<=\\p{Lu})(?=\\p{Lu}\\p{Ll})|[_$]+");

    private static final Set<Class<?>> CORE_TOPIC_SPI_BASES = Set.of(
        TopicSpec.class,
        KeyTopicSpec.class,
        TopicHandler.class,
        KeyTopicHandler.class,
        BatchTopicHandler.class,
        PipelineHandler.class
    );

    private static final ClassValue<TopicDescriptor<?>> TOPIC_CACHE = new ClassValue<>() {
        @Override
        protected TopicDescriptor<?> computeValue(Class<?> type) {
            return computeTopicDescriptor(type);
        }
    };

    private static final ClassValue<String> SIMPLE_NAME_CACHE = new ClassValue<>() {
        @Override
        protected String computeValue(Class<?> type) {
            return resolveName(type, null, Set.of());
        }
    };

    private SpecResolver() {}

    /**
     * Resolves the {@link TopicDescriptor} (topic name and payload {@link TypeRef}) for a
     * {@link TopicSpec} or handler class. Cached via {@link ClassValue}.
     */
    @SuppressWarnings("unchecked")
    public static <T> TopicDescriptor<T> resolveTopic(Class<? extends TopicSpec<T>> specClass) {
        return (TopicDescriptor<T>) TOPIC_CACHE.get(specClass);
    }

    /**
     * Resolves the {@link TopicDescriptor} for a {@link TopicSpec} class with unknown payload type.
     */
    public static TopicDescriptor<?> resolveTopicRaw(Class<?> specClass) {
        if (!TopicSpec.class.isAssignableFrom(specClass)) {
            throw new IllegalArgumentException(specClass.getName() + " does not implement TopicSpec");
        }
        return TOPIC_CACHE.get(specClass);
    }

    /** Resolves the persisted name for a {@link TopicSpec} or handler class. */
    public static String topicName(Class<? extends TopicSpec<?>> specClass) {
        return resolveTopicRaw(specClass).name();
    }

    /** Resolves the persisted name for a signal, state, or general annotated/named class. */
    public static String resolveName(Class<?> type) {
        return SIMPLE_NAME_CACHE.get(type);
    }

    /**
     * Resolves the persisted name for a spec/handler class implementing {@code rootSpec},
     * prioritizing a user-defined leaf sub-interface of {@code rootSpec} (excluding
     * {@code ignoredSpiBases}) when present.
     */
    public static String resolveName(
        Class<?> type,
        @Nullable Class<?> rootSpec,
        Set<Class<?>> ignoredSpiBases
    ) {
        Class<?> canonical = resolveCanonicalType(type, rootSpec, ignoredSpiBases);
        VardeName explicit = canonical.getAnnotation(VardeName.class);
        if (explicit != null) {
            return validateName(explicit.value(), canonical);
        }
        // If canonical is a user spec interface without @VardeName, also check the unwrapped class
        Class<?> unwrapped = unwrapProxy(type);
        if (canonical != unwrapped) {
            VardeName onHandler = unwrapped.getAnnotation(VardeName.class);
            if (onHandler != null) {
                return validateName(onHandler.value(), unwrapped);
            }
        }
        if (Proxy.isProxyClass(canonical)) {
            throw new IllegalArgumentException(
                "JDK dynamic proxy " + canonical.getName()
                    + " cannot be used to derive a name; implement a named spec interface or use class-based proxying");
        }
        String simple = canonical.getSimpleName();
        if (simple.isEmpty()) {
            throw new IllegalArgumentException(
                "Anonymous class " + canonical.getName() + " must be a named class or annotated with @VardeName");
        }
        String derived = deriveKebabName(simple);
        return validateName(derived, canonical);
    }

    /**
     * Returns the canonical class/interface representing a spec or handler: unwraps proxies and, if
     * the class implements a single user-defined leaf sub-interface of {@code rootSpec}, returns
     * that interface.
     */
    public static Class<?> resolveCanonicalType(
        Class<?> type,
        @Nullable Class<?> rootSpec,
        Set<Class<?>> ignoredSpiBases
    ) {
        Class<?> unwrapped = unwrapProxy(type);
        if (rootSpec == null || unwrapped.isInterface()) {
            return unwrapped;
        }
        Set<Class<?>> candidates = new LinkedHashSet<>();
        collectSpecInterfaces(unwrapped, rootSpec, ignoredSpiBases, candidates);
        if (candidates.isEmpty()) {
            return unwrapped;
        }
        // Keep only the most specific (leaf) sub-interfaces
        List<Class<?>> leaves = candidates.stream()
            .filter(c -> candidates.stream().noneMatch(other -> other != c && c.isAssignableFrom(other))).toList();
        if (leaves.size() > 1) {
            throw new IllegalArgumentException(
                unwrapped.getName() + " implements multiple unrelated " + rootSpec.getSimpleName()
                    + " interfaces: " + leaves.stream().map(Class::getName).toList());
        }
        return leaves.getFirst();
    }

    /** Unwraps common DI/AOP generated proxy subclasses (Spring CGLIB, Quarkus, Micronaut). */
    public static Class<?> unwrapProxy(Class<?> clazz) {
        Class<?> parent = clazz.getSuperclass();
        return isProxySubclass(clazz) && parent != null && parent != Object.class ? unwrapProxy(parent) : clazz;
    }

    private static boolean isProxySubclass(Class<?> clazz) {
        if (clazz.isInterface() || clazz.isPrimitive() || clazz.isArray() || Proxy.isProxyClass(clazz)) {
            return false;
        }
        String name = clazz.getName();
        return clazz.isSynthetic()
            || name.contains("$$")
            || name.endsWith("_ClientProxy")
            || name.endsWith("_Subclass")
            || name.contains("$Intercepted");
    }

    /**
     * Resolves the {@code argIndex}-th generic type argument of {@code targetInterface} as
     * implemented by {@code clazz}, substituting intermediate {@link TypeVariable} bindings.
     */
    public static Type resolveTypeArgument(Class<?> clazz, Class<?> targetInterface, int argIndex) {
        Class<?> unwrapped = unwrapProxy(clazz);
        Type resolved = findTypeArgument(unwrapped, targetInterface, argIndex, Map.of());
        if (resolved == null) {
            throw new IllegalArgumentException(
                unwrapped.getName() + " must declare a concrete type argument for "
                    + targetInterface.getSimpleName() + " (index " + argIndex + ")");
        }
        if (resolved instanceof TypeVariable<?>) {
            throw new IllegalArgumentException(
                unwrapped.getName() + " leaves type parameter '" + resolved.getTypeName()
                    + "' of " + targetInterface.getSimpleName() + " unresolved; use a concrete type");
        }
        return resolved;
    }

    /** Convenience wrapper returning {@link TypeRef} for {@link #resolveTypeArgument}. */
    @SuppressWarnings("unchecked")
    public static <T> TypeRef<T> resolveTypeRef(Class<?> clazz, Class<?> targetInterface, int argIndex) {
        return (TypeRef<T>) TypeRef.ofType(resolveTypeArgument(clazz, targetInterface, argIndex));
    }

    /** Converts a simple class name to kebab-case after stripping one conventional suffix. */
    public static String deriveKebabName(String simpleName) {
        String words = WORD.matcher(SUFFIX.matcher(simpleName).replaceFirst("")).replaceAll("-");
        return (words.startsWith("-") ? words.substring(1) : words).toLowerCase(Locale.ROOT);
    }

    private static TopicDescriptor<?> computeTopicDescriptor(Class<?> specClass) {
        Class<?> unwrapped = unwrapProxy(specClass);
        if (CORE_TOPIC_SPI_BASES.contains(unwrapped)
            || (unwrapped.isInterface() && unwrapped.getTypeParameters().length > 0)) {
            throw new IllegalArgumentException(
                "Cannot use SPI base interface " + unwrapped.getSimpleName() + " directly as a topic spec");
        }
        if (unwrapped.isHidden() && resolveCanonicalType(unwrapped, TopicSpec.class, CORE_TOPIC_SPI_BASES) == unwrapped) {
            String owner = unwrapped.getName().replaceFirst("\\$\\$Lambda.*", "");
            throw new VardeSetupException(Diagnostic.error("VRD-E302", "lambda registered as handler without a topic spec")
                .location(Diagnostic.Location.Kind.SOURCE, owner)
                .note("A lambda has no class name to derive a topic name from and erases its generic payload type.")
                .fix("Pass the topic spec explicitly using TopicHandler.forTopic(...)",
                    "TopicHandler.forTopic(MyTopic.class, task -> ...)", "java")
                .fix("Or implement TopicHandler<Payload> as a named class")
                .doc("docs/tasks.md#handlers")
                .build());
        }
        String name = resolveName(unwrapped, TopicSpec.class, CORE_TOPIC_SPI_BASES);
        Type payloadType = resolveTypeArgument(unwrapped, TopicSpec.class, 0);
        return new TopicDescriptor<>(name, TypeRef.ofType(payloadType));
    }

    private static void collectSpecInterfaces(
        Class<?> current,
        Class<?> rootSpec,
        Set<Class<?>> ignoredSpiBases,
        Set<Class<?>> out
    ) {
        for (Class<?> iface : current.getInterfaces()) {
            // A generic interface (such as an application's own base) leaves its payload
            // type open, so it is a reusable SPI base rather than the identity of one topic
            if (rootSpec.isAssignableFrom(iface)
                && iface.getTypeParameters().length == 0
                && !ignoredSpiBases.contains(iface)) {
                out.add(iface);
            }
            collectSpecInterfaces(iface, rootSpec, ignoredSpiBases, out);
        }
        Class<?> sup = current.getSuperclass();
        if (sup != null && sup != Object.class) {
            collectSpecInterfaces(sup, rootSpec, ignoredSpiBases, out);
        }
    }

    /** Looks for {@code target} above {@code type}, whose own type variables stand for {@code bindings}. */
    private static @Nullable Type findTypeArgument(
        @Nullable Type type, Class<?> target, int argIndex, Map<TypeVariable<?>, Type> bindings
    ) {
        Class<?> raw;
        Map<TypeVariable<?>, Type> own = new HashMap<>();
        if (type instanceof ParameterizedType generic) {
            raw = (Class<?>) generic.getRawType();
            Type[] args = generic.getActualTypeArguments();
            if (raw == target) {
                return substitute(args[argIndex], bindings);
            }
            for (int i = 0; i < args.length; i++) {
                own.put(raw.getTypeParameters()[i], substitute(args[i], bindings));
            }
        } else if (type instanceof Class<?> plain && plain != target) {
            raw = plain;
        } else {
            return null; // the top, or target without its type arguments
        }
        for (Type parent : raw.getGenericInterfaces()) {
            Type found = findTypeArgument(parent, target, argIndex, own);
            if (found != null) {
                return found;
            }
        }
        return findTypeArgument(raw.getGenericSuperclass(), target, argIndex, own);
    }

    private static Type substitute(Type type, Map<TypeVariable<?>, Type> bindings) {
        return switch (type) {
            case TypeVariable<?> variable -> bindings.getOrDefault(variable, variable);
            case ParameterizedType generic -> new Generic((Class<?>) generic.getRawType(), generic.getOwnerType(),
                Stream.of(generic.getActualTypeArguments()).map(arg -> substitute(arg, bindings)).toList());
            case GenericArrayType array -> new GenericArray(substitute(array.getGenericComponentType(), bindings));
            default -> type;
        };
    }

    private static String validateName(String name, Class<?> source) {
        return requireName(name, source.getName());
    }

    /** Returns {@code name} if it may be stored as the name of a topic, workflow or the like, which {@code what} says. */
    public static String requireName(String name, String what) {
        if (!SAFE_NAME.matcher(name).matches()) {
            throw new IllegalArgumentException(
                "Invalid name '" + name + "' for " + what
                    + ": must start with an alphanumeric character and contain only [A-Za-z0-9._:/-] (max 200 chars)");
        }
        return name;
    }

    /** Equal to the JDK's own {@link ParameterizedType} of the same type, and it to this one. */
    private record Generic(Class<?> rawType, @Nullable Type ownerType, List<Type> arguments) implements ParameterizedType {
        @Override
        public Type[] getActualTypeArguments() {
            return arguments.toArray(Type[]::new);
        }

        @Override
        public Type getRawType() {
            return rawType;
        }

        @Override
        public @Nullable Type getOwnerType() {
            return ownerType;
        }

        @Override
        public boolean equals(@Nullable Object o) {
            return o instanceof ParameterizedType other && rawType.equals(other.getRawType())
                && Objects.equals(ownerType, other.getOwnerType())
                && arguments.equals(List.of(other.getActualTypeArguments()));
        }

        @Override
        public int hashCode() {
            return arguments.hashCode() ^ Objects.hashCode(ownerType) ^ rawType.hashCode();
        }

        @Override
        public String toString() {
            return rawType.getName()
                + arguments.stream().map(Type::getTypeName).collect(Collectors.joining(", ", "<", ">"));
        }
    }

    /** Equal to the JDK's own {@link GenericArrayType} of the same type, and it to this one. */
    private record GenericArray(Type component) implements GenericArrayType {
        @Override
        public Type getGenericComponentType() {
            return component;
        }

        @Override
        public boolean equals(@Nullable Object o) {
            return o instanceof GenericArrayType other && component.equals(other.getGenericComponentType());
        }

        @Override
        public int hashCode() {
            return component.hashCode();
        }

        @Override
        public String toString() {
            return component.getTypeName() + "[]";
        }
    }
}
