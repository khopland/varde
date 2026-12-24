package io.github.khopland.varde.workflow;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TypeRef;
import java.lang.invoke.MethodType;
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
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/** Turns the inputs, results and signals of runs into bytes and back, with the engine's codecs. */
final class Values {

    private static final String NULL = "null";
    private static final String TEXT = "text";
    private static final byte[] NO_BYTES = {};

    /**
     * A value as the journal keeps it. {@code type} is its class, unless the step declares exactly that one;
     * {@code live} is the value itself, which only {@link #live()} keeps.
     */
    @SuppressWarnings("ArrayRecordComponent")
    record Stored(@Nullable String type, String contentType, byte[] bytes, @Nullable Object live) {

        Stored(@Nullable String type, String contentType, byte[] bytes) {
            this(type, contentType, bytes, null);
        }

        static Stored text(String text) {
            return new Stored(null, TEXT, text.getBytes(StandardCharsets.UTF_8));
        }

        String text() {
            return new String(bytes, StandardCharsets.UTF_8);
        }
    }

    private static final Map<Class<?>, Function<String, ?>> PARSERS = Map.ofEntries(
        Map.entry(Integer.class, Integer::valueOf), Map.entry(Long.class, Long::valueOf),
        Map.entry(Short.class, Short::valueOf), Map.entry(Byte.class, Byte::valueOf),
        Map.entry(Double.class, Double::valueOf), Map.entry(Float.class, Float::valueOf),
        Map.entry(Boolean.class, Boolean::valueOf), Map.entry(Character.class, (String s) -> s.charAt(0)),
        Map.entry(BigDecimal.class, BigDecimal::new), Map.entry(BigInteger.class, BigInteger::new),
        Map.entry(UUID.class, UUID::fromString), Map.entry(Instant.class, Instant::parse),
        Map.entry(Duration.class, Duration::parse), Map.entry(LocalDate.class, LocalDate::parse));

    private final Map<String, Class<?>> aliases;
    private final @Nullable PayloadCodecs codecs;
    private final Map<String, Class<?>> classes = new ConcurrentHashMap<>();

    Values(Map<String, Class<?>> aliases, @Nullable PayloadCodecs codecs) {
        this.aliases = aliases;
        this.codecs = codecs;
    }

    /** Keeps the values themselves, for runs that never leave this process. */
    static Values live() {
        return new Values(Map.of(), null);
    }

    /** Encodes a value that may be of a more specific class than {@code declared}. */
    Stored encode(String what, @Nullable Object value, Type declared) {
        if (value == null || codecs == null || isExact(declared)) {
            return encodeExactly(what, value, declared);
        }
        if (value instanceof Collection<?> || value instanceof Map<?, ?> || value instanceof Optional<?>) {
            throw new CheckpointException(what + " is a " + value.getClass().getName() + ", which could not be read"
                + " back without the type of its elements. Declare it with a key: Workflow.Key.of(\"items\", new"
                + " TypeRef<List<Item>>() {})");
        }
        Class<?> type = value instanceof Enum<?> e ? e.getDeclaringClass() : value.getClass();
        Stored stored = encodeExactly(what, value, type);
        return type.equals(declared) ? stored : new Stored(type.getName(), stored.contentType(), stored.bytes());
    }

    Stored encodeExactly(String what, @Nullable Object value, Type type) {
        if (value == null || codecs == null) {
            return new Stored(null, NULL, NO_BYTES, value);
        }
        PayloadCodec<Object> codec = codec(what, type);
        return new Stored(null, codec.contentType(), codec.encode(value));
    }

    /** Reads bytes that the codec for {@code type} has written. */
    @Nullable Object read(String what, byte[] bytes, Type type) {
        return codec(what, type).decode(bytes);
    }

    @Nullable Object decode(String what, Stored stored, Type declared) {
        if (stored.contentType().equals(NULL)) {
            return stored.live();
        }
        Class<?> bound = rawClass(declared);
        Type type = declared;
        if (stored.type() != null) {
            Class<?> recorded = classNamed(what, stored.type());
            if (!box(bound).isAssignableFrom(recorded)) {
                throw new CheckpointException(what + " holds a " + recorded.getName() + ", which is not a "
                    + declared.getTypeName());
            }
            type = recorded;
        }
        PayloadCodec<Object> codec = codec(what, type);
        if (!codec.contentType().equals(stored.contentType())) {
            throw new CheckpointException(what + " was stored as '" + stored.contentType() + "', but the codec for "
                + type.getTypeName() + " now produces '" + codec.contentType() + "'");
        }
        return codec.decode(stored.bytes());
    }

    /** The class that was recorded as {@code name}, which may have moved since. */
    Class<?> classNamed(String what, String name) {
        Class<?> known = aliases.getOrDefault(name, classes.get(name));
        if (known != null) {
            return known;
        }
        Throwable failure = null;
        for (ClassLoader loader : new @Nullable ClassLoader[] {
            Thread.currentThread().getContextClassLoader(), Values.class.getClassLoader()}) {
            try {
                Class<?> found = Class.forName(name, false, loader);
                classes.put(name, found);
                return found;
            } catch (ClassNotFoundException | LinkageError e) {
                failure = e;
            }
        }
        throw new CheckpointException(what + " holds a " + name + ", which no longer exists. If the class was renamed or"
            + " moved, register VardeWorkflows.builder().typeAlias(\"" + name + "\", NewName.class)", failure);
    }

    @SuppressWarnings("unchecked")
    private PayloadCodec<Object> codec(String what, Type type) {
        PayloadCodec<?> codec = codecs == null ? null : codecs.codecFor(TypeRef.ofType(type));
        if (codec == null && type instanceof Class<?> c) {
            codec = scalarCodec(box(c));
        }
        if (codec == null) {
            throw new CheckpointException("No PayloadCodec can store " + what + " (" + type.getTypeName() + "). Register one"
                + " with Varde.builder(ds).codecs(...), for example new JacksonPayloadCodecs(JsonMapper.builder().build())");
        }
        return (PayloadCodec<Object>) codec;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static @Nullable PayloadCodec<?> scalarCodec(Class<?> type) {
        if (type.isEnum()) {
            return new Scalar(name -> Enum.valueOf((Class<? extends Enum>) type, name), value -> ((Enum<?>) value).name());
        }
        Function<String, ?> parser = PARSERS.get(type);
        return parser == null ? null : new Scalar(parser, Object::toString);
    }

    private record Scalar(Function<String, ?> parser, Function<Object, String> printer) implements PayloadCodec<Object> {
        @Override
        public String contentType() {
            return TEXT;
        }

        @Override
        public byte[] encode(Object value) {
            return printer.apply(value).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public @Nullable Object decode(byte[] bytes) {
            return parser.apply(new String(bytes, StandardCharsets.UTF_8));
        }
    }

    /** Whether the type says what its elements are, so that a value can be read back without knowing its class. */
    private static boolean isExact(Type type) {
        return switch (type) {
            case ParameterizedType p -> Stream.of(p.getActualTypeArguments()).allMatch(Values::isConcrete);
            case GenericArrayType g -> isConcrete(g.getGenericComponentType());
            default -> false;
        };
    }

    private static boolean isConcrete(Type type) {
        return type instanceof Class<?> || isExact(type) || (type instanceof WildcardType w
            && Stream.concat(Stream.of(w.getUpperBounds()), Stream.of(w.getLowerBounds())).allMatch(Values::isConcrete));
    }

    static Class<?> rawClass(Type type) {
        return switch (type) {
            case Class<?> c -> c;
            case ParameterizedType p -> rawClass(p.getRawType());
            case GenericArrayType g -> rawClass(g.getGenericComponentType()).arrayType();
            case TypeVariable<?> v -> rawClass(v.getBounds()[0]);
            case WildcardType w -> rawClass(w.getUpperBounds()[0]);
            default -> Object.class;
        };
    }

    private static Class<?> box(Class<?> type) {
        return MethodType.methodType(type).wrap().returnType();
    }
}
