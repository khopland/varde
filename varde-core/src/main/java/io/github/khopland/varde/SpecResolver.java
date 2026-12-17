package io.github.khopland.varde;

import java.lang.reflect.GenericArrayType;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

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
    public record TopicDescriptor<T>(String name, TypeRef<T> payloadType) {
        public TopicDescriptor {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(payloadType, "payloadType");
            if (name.isBlank()) {
                throw new IllegalArgumentException("Topic name must not be blank");
            }
        }
    }

    private static final Pattern SAFE_NAME = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$");

    private static final List<String> DEFAULT_SUFFIXES = List.of(
        "BatchTopicHandler",
        "PipelineHandler",
        "KeyTopicHandler",
        "TopicHandler",
        "WorkflowHandler",
        "FeedHandler",
        "Handler",
        "Topic",
        "Workflow",
        "Feed"
    );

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
        Objects.requireNonNull(specClass, "specClass");
        return (TopicDescriptor<T>) TOPIC_CACHE.get(specClass);
    }

    /**
     * Resolves the {@link TopicDescriptor} for a {@link TopicSpec} class with unknown payload type.
     */
    public static TopicDescriptor<?> resolveTopicRaw(Class<?> specClass) {
        Objects.requireNonNull(specClass, "specClass");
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
        Objects.requireNonNull(type, "type");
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
        Class<?> unwrapped = unwrapProxy(Objects.requireNonNull(type, "type"));
        if (rootSpec == null || unwrapped.isInterface()) {
            return unwrapped;
        }
        Set<Class<?>> candidates = new LinkedHashSet<>();
        collectSpecInterfaces(unwrapped, rootSpec, ignoredSpiBases, candidates);
        if (candidates.isEmpty()) {
            return unwrapped;
        }
        // Keep only the most specific (leaf) sub-interfaces
        List<Class<?>> leaves = new ArrayList<>();
        for (Class<?> c : candidates) {
            boolean isSuperOfAnother = false;
            for (Class<?> other : candidates) {
                if (other != c && c.isAssignableFrom(other)) {
                    isSuperOfAnother = true;
                    break;
                }
            }
            if (!isSuperOfAnother) {
                leaves.add(c);
            }
        }
        if (leaves.size() > 1) {
            throw new IllegalArgumentException(
                unwrapped.getName() + " implements multiple unrelated " + rootSpec.getSimpleName()
                    + " interfaces: " + leaves.stream().map(Class::getName).toList());
        }
        return leaves.getFirst();
    }

    /** Unwraps common DI/AOP generated proxy subclasses (Spring CGLIB, Quarkus, Micronaut). */
    public static Class<?> unwrapProxy(Class<?> clazz) {
        Class<?> current = Objects.requireNonNull(clazz, "clazz");
        while (isProxySubclass(current)) {
            Class<?> superClass = current.getSuperclass();
            if (superClass == null || superClass == Object.class || superClass == Proxy.class) {
                break;
            }
            current = superClass;
        }
        return current;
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
        Objects.requireNonNull(clazz, "clazz");
        Objects.requireNonNull(targetInterface, "targetInterface");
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
        String base = simpleName;
        for (String suffix : DEFAULT_SUFFIXES) {
            if (base.endsWith(suffix) && base.length() > suffix.length()) {
                base = base.substring(0, base.length() - suffix.length());
                break;
            }
        }
        StringBuilder out = new StringBuilder(base.length() + 8);
        for (int i = 0; i < base.length(); i++) {
            char c = base.charAt(i);
            if (c == '_' || c == '$') {
                if (!out.isEmpty() && out.charAt(out.length() - 1) != '-') {
                    out.append('-');
                }
                continue;
            }
            if (Character.isUpperCase(c)) {
                if (i > 0 && !out.isEmpty() && out.charAt(out.length() - 1) != '-') {
                    char prev = base.charAt(i - 1);
                    boolean prevLowerOrDigit = Character.isLowerCase(prev) || Character.isDigit(prev);
                    boolean nextLower = (i + 1 < base.length()) && Character.isLowerCase(base.charAt(i + 1));
                    if (prevLowerOrDigit || (Character.isUpperCase(prev) && nextLower)) {
                        out.append('-');
                    }
                }
                out.append(Character.toLowerCase(c));
            } else {
                out.append(c);
            }
        }
        return out.toString().toLowerCase(Locale.ROOT);
    }

    private static TopicDescriptor<?> computeTopicDescriptor(Class<?> specClass) {
        Class<?> unwrapped = unwrapProxy(specClass);
        if (CORE_TOPIC_SPI_BASES.contains(unwrapped)
            || (unwrapped.isInterface() && unwrapped.getTypeParameters().length > 0)) {
            throw new IllegalArgumentException(
                "Cannot use SPI base interface " + unwrapped.getSimpleName() + " directly as a topic spec");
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
            // A generic interface (EncryptedTopicHandler<T>, or an application's own base) leaves its payload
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

    private static @Nullable Type findTypeArgument(
        Class<?> current,
        Class<?> targetInterface,
        int argIndex,
        Map<TypeVariable<?>, Type> bindings
    ) {
        for (Type genericIface : current.getGenericInterfaces()) {
            Type found = inspectGenericSuper(genericIface, targetInterface, argIndex, bindings);
            if (found != null) {
                return found;
            }
        }
        Type genericSuper = current.getGenericSuperclass();
        if (genericSuper != null && genericSuper != Object.class) {
            return inspectGenericSuper(genericSuper, targetInterface, argIndex, bindings);
        }
        return null;
    }

    private static @Nullable Type inspectGenericSuper(
        Type superType,
        Class<?> targetInterface,
        int argIndex,
        Map<TypeVariable<?>, Type> currentBindings
    ) {
        if (superType instanceof ParameterizedType pt) {
            Class<?> raw = (Class<?>) pt.getRawType();
            Type[] actualArgs = pt.getActualTypeArguments();
            if (raw == targetInterface) {
                return substitute(actualArgs[argIndex], currentBindings);
            }
            TypeVariable<?>[] typeParams = raw.getTypeParameters();
            Map<TypeVariable<?>, Type> nextBindings = new HashMap<>();
            for (int i = 0; i < typeParams.length && i < actualArgs.length; i++) {
                nextBindings.put(typeParams[i], substitute(actualArgs[i], currentBindings));
            }
            return findTypeArgument(raw, targetInterface, argIndex, nextBindings);
        }
        if (superType instanceof Class<?> raw) {
            if (raw == targetInterface) {
                return null; // raw implementation without type arguments
            }
            return findTypeArgument(raw, targetInterface, argIndex, Map.of());
        }
        return null;
    }

    private static Type substitute(Type type, Map<TypeVariable<?>, Type> bindings) {
        if (type instanceof TypeVariable<?> tv) {
            Type bound = bindings.get(tv);
            return bound != null ? bound : type;
        }
        if (type instanceof ParameterizedType pt) {
            Type[] args = pt.getActualTypeArguments();
            Type[] resolvedArgs = new Type[args.length];
            boolean changed = false;
            for (int i = 0; i < args.length; i++) {
                resolvedArgs[i] = substitute(args[i], bindings);
                if (!Objects.equals(resolvedArgs[i], args[i])) {
                    changed = true;
                }
            }
            if (!changed) {
                return pt;
            }
            Type owner = pt.getOwnerType() != null ? substitute(pt.getOwnerType(), bindings) : null;
            return new ResolvedParameterizedType((Class<?>) pt.getRawType(), owner, List.of(resolvedArgs));
        }
        if (type instanceof GenericArrayType gat) {
            Type comp = substitute(gat.getGenericComponentType(), bindings);
            return Objects.equals(comp, gat.getGenericComponentType()) ? gat : new ResolvedGenericArrayType(comp);
        }
        return type;
    }

    private static String validateName(String name, Class<?> source) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException(
                "Resolved name for " + source.getName() + " must not be null or blank");
        }
        if (!SAFE_NAME.matcher(name).matches()) {
            throw new IllegalArgumentException(
                "Invalid name '" + name + "' for " + source.getName()
                    + ": must start with an alphanumeric character and contain only [A-Za-z0-9._:/-] (max 200 chars)");
        }
        return name;
    }

    private record ResolvedParameterizedType(
        Class<?> rawType,
        @Nullable Type ownerType,
        List<Type> actualTypeArguments
    ) implements ParameterizedType {
        @Override
        public Type[] getActualTypeArguments() {
            return actualTypeArguments.toArray(Type[]::new);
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
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof ParameterizedType other)) {
                return false;
            }
            return Objects.equals(ownerType, other.getOwnerType())
                && Objects.equals(rawType, other.getRawType())
                && java.util.Arrays.equals(getActualTypeArguments(), other.getActualTypeArguments());
        }

        @Override
        public int hashCode() {
            return java.util.Arrays.hashCode(getActualTypeArguments())
                ^ Objects.hashCode(ownerType)
                ^ Objects.hashCode(rawType);
        }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder(rawType.getName()).append('<');
            for (int i = 0; i < actualTypeArguments.size(); i++) {
                if (i > 0) {
                    sb.append(", ");
                }
                sb.append(actualTypeArguments.get(i).getTypeName());
            }
            return sb.append('>').toString();
        }
    }

    private record ResolvedGenericArrayType(Type genericComponentType) implements GenericArrayType {
        @Override
        public Type getGenericComponentType() {
            return genericComponentType;
        }

        @Override
        public boolean equals(Object o) {
            return this == o
                || (o instanceof GenericArrayType other
                    && Objects.equals(genericComponentType, other.getGenericComponentType()));
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(genericComponentType);
        }

        @Override
        public String toString() {
            return genericComponentType.getTypeName() + "[]";
        }
    }
}
