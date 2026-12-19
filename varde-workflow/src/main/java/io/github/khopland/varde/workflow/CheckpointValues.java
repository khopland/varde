package io.github.khopland.varde.workflow;

import java.lang.reflect.GenericArrayType;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TypeRef;

import org.jspecify.annotations.Nullable;

/**
 * Encodes step results for storage and decodes them on replay.
 *
 * <p>Type resolution, in order:
 * <ol>
 *   <li>An <em>exact</em> declared type (an explicit {@link TypeRef}, or a parameterized / generic-array method
 *       return type) is used both ways.</li>
 *   <li>Otherwise the value's runtime class is stored in {@code value_type} and resolved again on replay
 *       (through {@link VardeWorkflows.Builder#typeAlias type aliases} first), checked against the declared class
 *       when there is one.</li>
 *   <li>A non-empty {@code Collection}, {@code Map} or {@code Optional} without an exact type fails fast: its
 *       runtime class says nothing about its elements. Empty ones are stored as a marker and replayed as the
 *       canonical empty value.</li>
 * </ol>
 */
final class CheckpointValues {

    /** {@code content_type} of a {@code null} result. */
    static final String NULL = "null";
    /** {@code content_type} of a step without a result. */
    static final String VOID = "void";
    /** {@code content_type} of an empty collection, map or optional stored without element type. */
    static final String EMPTY = "empty";

    private static final byte[] NO_BYTES = new byte[0];

    private final Map<String, Class<?>> aliases;
    private final ConcurrentHashMap<String, Class<?>> resolved = new ConcurrentHashMap<>();

    CheckpointValues(Map<String, Class<?>> aliases) {
        this.aliases = Map.copyOf(aliases);
    }

    /** A value as stored in {@code varde.workflow_event}. */
    @SuppressWarnings("ArrayRecordComponent")
    record Stored(@Nullable String valueType, String contentType, byte[] payload) {}

    /**
     * The declared type of a step result: {@code exact} types are used as-is; inexact ones only bound the
     * runtime class ({@code null} when nothing is known).
     */
    record Declared(@Nullable Type type, boolean exact) {
        static final Declared NONE = new Declared(null, false);

        static Declared exact(Type type) {
            return new Declared(type, true);
        }

        /** A method's resolved generic return type: parameterized and array types are exact, classes a bound. */
        static Declared ofReturnType(Type type) {
            if (type instanceof Class<?>) {
                return new Declared(type, false);
            }
            if (isConcrete(type)) {
                return exact(type);
            }
            return new Declared(rawClass(type), false);
        }
    }

    static Stored voidResult() {
        return new Stored(null, VOID, NO_BYTES);
    }

    Stored encode(String step, @Nullable Object value, Declared declared, PayloadCodecs codecs) {
        if (value == null) {
            return new Stored(null, NULL, NO_BYTES);
        }
        Type type;
        String valueType;
        if (declared.exact() && declared.type() != null) {
            type = declared.type();
            valueType = type.getTypeName();
        } else {
            String emptyKind = emptyKind(value);
            if (emptyKind != null) {
                return new Stored(emptyKind, EMPTY, NO_BYTES);
            }
            if (value instanceof Collection<?> || value instanceof Map<?, ?> || value instanceof Optional<?>) {
                throw new CheckpointException("Step '" + step + "' returned a non-empty " + value.getClass().getName()
                    + " without element type information, so it could not be replayed faithfully. Return it from an"
                    + " interface method with a generic return type through cp.use(service), or pass a TypeRef:"
                    + " cp.step(\"" + step + "\", new TypeRef<List<Item>>() {}, ...)");
            }
            // An enum constant with a body is an anonymous subclass; store the enum itself.
            Class<?> cls = value instanceof Enum<?> e ? e.getDeclaringClass() : value.getClass();
            type = cls;
            valueType = cls.getName();
        }
        PayloadCodec<Object> codec = codec(step, type, codecs);
        return new Stored(valueType, codec.contentType(), codec.encode(value));
    }

    @Nullable Object decode(String step, Stored stored, Declared declared, PayloadCodecs codecs) {
        String contentType = stored.contentType();
        if (NULL.equals(contentType) || VOID.equals(contentType)) {
            return null;
        }
        if (EMPTY.equals(contentType)) {
            return emptyValue(step, stored.valueType(), declared);
        }
        Type type;
        if (declared.exact() && declared.type() != null) {
            type = declared.type();
        } else {
            String valueType = stored.valueType();
            if (valueType == null) {
                throw new CheckpointException("Checkpoint of step '" + step + "' has no value_type");
            }
            Class<?> cls = resolve(step, valueType);
            Type bound = declared.type();
            if (bound != null && !box(rawClass(bound)).isAssignableFrom(cls)) {
                throw new CheckpointException("Checkpoint of step '" + step + "' holds a " + cls.getName()
                    + ", which is not a " + bound.getTypeName() + " as the step now returns");
            }
            type = cls;
        }
        PayloadCodec<Object> codec = codec(step, type, codecs);
        if (!codec.contentType().equals(contentType)) {
            throw new CheckpointException("Checkpoint of step '" + step + "' was stored as '" + contentType
                + "', but the codec for " + type.getTypeName() + " now produces '" + codec.contentType() + "'");
        }
        return codec.decode(stored.payload());
    }

    private Class<?> resolve(String step, String name) {
        Class<?> alias = aliases.get(name);
        if (alias != null) {
            return alias;
        }
        Class<?> cached = resolved.get(name);
        if (cached != null) {
            return cached;
        }
        Class<?> cls;
        try {
            ClassLoader loader = Thread.currentThread().getContextClassLoader();
            cls = Class.forName(name, false, loader != null ? loader : CheckpointValues.class.getClassLoader());
        } catch (ClassNotFoundException | LinkageError e) {
            try {
                cls = Class.forName(name, false, CheckpointValues.class.getClassLoader());
            } catch (ClassNotFoundException | LinkageError again) {
                CheckpointException failure = new CheckpointException("Checkpoint of step '" + step + "' holds a "
                    + name + ", which no longer exists. If the class was renamed or moved, register"
                    + " VardeWorkflows.builder().typeAlias(\"" + name + "\", NewName.class)", e);
                failure.addSuppressed(again);
                throw failure;
            }
        }
        resolved.putIfAbsent(name, cls);
        return cls;
    }

    @SuppressWarnings("unchecked")
    private static PayloadCodec<Object> codec(String step, Type type, PayloadCodecs codecs) {
        PayloadCodec<?> codec = codecs.codecFor(TypeRef.ofType(type));
        if (codec == null && type instanceof Class<?> cls) {
            codec = ScalarCodec.forClass(cls);
        }
        if (codec == null) {
            throw new CheckpointException("No PayloadCodec can store the result of step '" + step + "' ("
                + type.getTypeName() + "). Register one with Varde.builder(ds).codecs(...), for example"
                + " new JacksonPayloadCodecs(JsonMapper.builder().build())");
        }
        return (PayloadCodec<Object>) codec;
    }

    private static @Nullable String emptyKind(Object value) {
        return switch (value) {
            case Optional<?> o when o.isEmpty() -> Optional.class.getName();
            case Map<?, ?> m when m.isEmpty() -> Map.class.getName();
            case Set<?> s when s.isEmpty() -> Set.class.getName();
            case Collection<?> c when c.isEmpty() -> List.class.getName();
            default -> null;
        };
    }

    private static Object emptyValue(String step, @Nullable String kind, Declared declared) {
        Object empty;
        if (Optional.class.getName().equals(kind)) {
            empty = Optional.empty();
        } else if (Map.class.getName().equals(kind)) {
            empty = Map.of();
        } else if (Set.class.getName().equals(kind)) {
            empty = Set.of();
        } else if (List.class.getName().equals(kind)) {
            empty = List.of();
        } else {
            throw new CheckpointException("Checkpoint of step '" + step + "' has unknown empty kind " + kind);
        }
        Type bound = declared.type();
        if (bound == null) {
            return empty;
        }
        Class<?> target = rawClass(bound);
        if (target.isInstance(empty)) {
            return empty;
        }
        // A concrete collection type (ArrayList, TreeMap, ...): a fresh empty instance.
        if (Collection.class.isAssignableFrom(target) || Map.class.isAssignableFrom(target)) {
            try {
                return target.getDeclaredConstructor().newInstance();
            } catch (ReflectiveOperationException | RuntimeException e) {
                throw new CheckpointException("Cannot create an empty " + target.getName() + " for step '" + step + "'", e);
            }
        }
        throw new CheckpointException("Checkpoint of step '" + step + "' holds an empty " + kind
            + ", which is not a " + bound.getTypeName() + " as the step now returns");
    }

    /** True when {@code type} names no type variable, so it can be decoded exactly as declared. */
    static boolean isConcrete(Type type) {
        return switch (type) {
            case Class<?> _ -> true;
            case ParameterizedType p -> {
                for (Type arg : p.getActualTypeArguments()) {
                    if (!isConcrete(arg)) {
                        yield false;
                    }
                }
                yield true;
            }
            case GenericArrayType g -> isConcrete(g.getGenericComponentType());
            case WildcardType w -> {
                for (Type b : w.getUpperBounds()) {
                    if (!isConcrete(b)) {
                        yield false;
                    }
                }
                for (Type b : w.getLowerBounds()) {
                    if (!isConcrete(b)) {
                        yield false;
                    }
                }
                yield true;
            }
            default -> false;
        };
    }

    static Class<?> rawClass(Type type) {
        return switch (type) {
            case Class<?> c -> c;
            case ParameterizedType p -> rawClass(p.getRawType());
            case GenericArrayType g -> rawClass(g.getGenericComponentType()).arrayType();
            case TypeVariable<?> v -> v.getBounds().length > 0 ? rawClass(v.getBounds()[0]) : Object.class;
            case WildcardType w -> w.getUpperBounds().length > 0 ? rawClass(w.getUpperBounds()[0]) : Object.class;
            default -> Object.class;
        };
    }

    static Class<?> box(Class<?> cls) {
        if (!cls.isPrimitive()) {
            return cls;
        }
        return switch (cls.getName()) {
            case "int" -> Integer.class;
            case "long" -> Long.class;
            case "boolean" -> Boolean.class;
            case "double" -> Double.class;
            case "float" -> Float.class;
            case "short" -> Short.class;
            case "byte" -> Byte.class;
            case "char" -> Character.class;
            default -> Void.class;
        };
    }

    /**
     * Text codecs for common scalar types, used when the configured codecs have none (Varde's built-ins cover only
     * {@code String}, {@code byte[]} and {@code Void}), so checkpointing counts, flags, ids and enums needs no JSON.
     */
    private static final class ScalarCodec<T> implements PayloadCodec<T> {

        private static final Map<Class<?>, Function<String, ?>> PARSERS = Map.ofEntries(
            Map.entry(Integer.class, Integer::valueOf),
            Map.entry(Long.class, Long::valueOf),
            Map.entry(Short.class, Short::valueOf),
            Map.entry(Byte.class, Byte::valueOf),
            Map.entry(Double.class, Double::valueOf),
            Map.entry(Float.class, Float::valueOf),
            Map.entry(Boolean.class, Boolean::valueOf),
            Map.entry(Character.class, (String s) -> s.charAt(0)),
            Map.entry(BigDecimal.class, BigDecimal::new),
            Map.entry(BigInteger.class, BigInteger::new),
            Map.entry(UUID.class, UUID::fromString),
            Map.entry(Instant.class, Instant::parse),
            Map.entry(Duration.class, Duration::parse),
            Map.entry(LocalDate.class, LocalDate::parse)
        );

        private final Function<String, ? extends T> parser;
        private final Function<? super T, String> printer;

        private ScalarCodec(Function<String, ? extends T> parser, Function<? super T, String> printer) {
            this.parser = parser;
            this.printer = printer;
        }

        @SuppressWarnings({"unchecked", "rawtypes"})
        static @Nullable PayloadCodec<?> forClass(Class<?> cls) {
            if (cls.isEnum()) {
                Class<? extends Enum> enumClass = (Class<? extends Enum>) cls;
                return new ScalarCodec<Enum<?>>(name -> Enum.valueOf(enumClass, name), Enum::name);
            }
            Function<String, ?> parser = PARSERS.get(cls);
            return parser == null ? null : new ScalarCodec<>(parser, Object::toString);
        }

        @Override
        public String contentType() {
            return "text";
        }

        @Override
        public byte[] encode(T payload) {
            return printer.apply(payload).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public T decode(byte[] bytes) {
            return parser.apply(new String(bytes, StandardCharsets.UTF_8));
        }
    }
}
