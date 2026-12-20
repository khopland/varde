package io.github.khopland.varde;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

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
        return type -> {
            if (type.type() == String.class) {
                return STRING_CODEC;
            }
            if (type.type() == byte[].class) {
                return BYTES_CODEC;
            }
            if (type.type() == Void.class) {
                return VOID_CODEC;
            }
            return null;
        };
    }

    /** Chains multiple resolvers in order; the first non-null codec wins. */
    static PayloadCodecs chain(List<PayloadCodecs> resolvers) {
        List<PayloadCodecs> copy = List.copyOf(resolvers);
        return new PayloadCodecs() {
            @Override
            public @Nullable PayloadCodec<?> codecFor(TypeRef<?> type) {
                for (PayloadCodecs resolver : copy) {
                    PayloadCodec<?> codec = resolver.codecFor(type);
                    if (codec != null) {
                        return codec;
                    }
                }
                return null;
            }

            @Override
            public @Nullable PayloadCodec<?> codecFor(String topic, TypeRef<?> type) {
                for (PayloadCodecs resolver : copy) {
                    PayloadCodec<?> codec = resolver.codecFor(topic, type);
                    if (codec != null) {
                        return codec;
                    }
                }
                return null;
            }
        };
    }

    PayloadCodec<String> STRING_CODEC = new PayloadCodec<>() {
        @Override
        public String contentType() {
            return "text";
        }

        @Override
        public byte[] encode(String payload) {
            return Objects.requireNonNull(payload, "payload").getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String decode(byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
    };

    PayloadCodec<byte[]> BYTES_CODEC = new PayloadCodec<>() {
        @Override
        public String contentType() {
            return "bin";
        }

        @Override
        public byte[] encode(byte[] payload) {
            return payload.clone();
        }

        @Override
        public byte[] decode(byte[] bytes) {
            return bytes.clone();
        }
    };

    PayloadCodec<Void> VOID_CODEC = new PayloadCodec<>() {
        @Override
        public String contentType() {
            return "empty";
        }

        @Override
        public byte[] encode(Void payload) {
            return new byte[0];
        }

        @Override
        public @Nullable Void decode(byte[] bytes) {
            return null;
        }
    };
}
