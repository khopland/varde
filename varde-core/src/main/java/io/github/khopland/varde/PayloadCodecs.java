package io.github.khopland.varde;

import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/**
 * Resolves a {@link PayloadCodec} for a {@link TypeRef}.
 */
@FunctionalInterface
public interface PayloadCodecs {

    @Nullable PayloadCodec<?> codecFor(TypeRef<?> type);

    /**
     * Topic-aware variant of {@link #codecFor(TypeRef)}. Override to select codecs per topic
     * (for example, encrypting or compressing only specific topics).
     */
    default @Nullable PayloadCodec<?> codecFor(String topic, TypeRef<?> type) {
        return codecFor(type);
    }

    static PayloadCodecs builtIn() {
        Map<Type, PayloadCodec<?>> codecs =
            Map.of(String.class, STRING_CODEC, byte[].class, BYTES_CODEC, Void.class, VOID_CODEC);
        return type -> codecs.get(type.type());
    }

    /** Chains multiple resolvers in order; the first non-null codec wins. */
    static PayloadCodecs chain(List<PayloadCodecs> resolvers) {
        List<PayloadCodecs> copy = List.copyOf(resolvers);
        return new PayloadCodecs() {
            @Override
            public @Nullable PayloadCodec<?> codecFor(TypeRef<?> type) {
                return first(resolver -> resolver.codecFor(type));
            }

            @Override
            public @Nullable PayloadCodec<?> codecFor(String topic, TypeRef<?> type) {
                return first(resolver -> resolver.codecFor(topic, type));
            }

            private @Nullable PayloadCodec<?> first(Function<PayloadCodecs, @Nullable PayloadCodec<?>> lookup) {
                for (PayloadCodecs resolver : copy) {
                    PayloadCodec<?> codec = lookup.apply(resolver);
                    if (codec != null) {
                        return codec;
                    }
                }
                return null;
            }
        };
    }

    PayloadCodec<String> STRING_CODEC = new BuiltInCodec<>(
        "text", text -> text.getBytes(StandardCharsets.UTF_8), bytes -> new String(bytes, StandardCharsets.UTF_8));

    PayloadCodec<byte[]> BYTES_CODEC = new BuiltInCodec<>("bin", byte[]::clone, byte[]::clone);

    PayloadCodec<Void> VOID_CODEC = new BuiltInCodec<>("empty", _ -> new byte[0], _ -> null);
}

record BuiltInCodec<T>(
    String contentType, Function<T, byte[]> encoder, Function<byte[], @Nullable T> decoder
) implements PayloadCodec<T> {
    @Override
    public byte[] encode(T payload) {
        return encoder.apply(payload);
    }

    @Override
    public @Nullable T decode(byte[] bytes) {
        return decoder.apply(bytes);
    }
}
