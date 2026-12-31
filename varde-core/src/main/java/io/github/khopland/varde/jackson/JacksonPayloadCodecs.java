package io.github.khopland.varde.jackson;

import java.util.Objects;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TypeRef;

import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.json.JsonMapper;

/**
 * Jackson 3 byte-native JSON codec supporting generic {@link TypeRef} payloads.
 * Defers {@code byte[]} and {@code Void} to {@link PayloadCodecs#builtIn()} so raw binary
 * payloads are never Base64-wrapped inside JSON. A {@code String} is written as JSON, and one that was written as plain
 * text, before an application had Jackson, is still read as such.
 */
public final class JacksonPayloadCodecs implements PayloadCodecs {

    private final JsonMapper mapper;

    public JacksonPayloadCodecs(JsonMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper, "mapper");
    }

    @Override
    public @Nullable PayloadCodec<?> codecFor(TypeRef<?> type) {
        if (type.type() == byte[].class || type.type() == Void.class) {
            return null;
        }
        boolean text = type.type() == String.class;
        JavaType javaType = mapper.constructType(type.type());
        return new PayloadCodec<Object>() {
            @Override
            public String contentType() {
                return "json";
            }

            @Override
            public byte[] encode(Object payload) {
                return mapper.writeValueAsBytes(payload);
            }

            @Override
            public Object decode(byte[] bytes) {
                return mapper.readValue(bytes, javaType);
            }

            @Override
            public @Nullable Object decode(byte[] bytes, String contentType) {
                return text && PayloadCodecs.STRING_CODEC.contentType().equals(contentType)
                    ? PayloadCodecs.STRING_CODEC.decode(bytes) : decode(bytes);
            }
        };
    }
}
