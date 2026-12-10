package io.github.khopland.varde.jackson;

import java.util.Objects;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TypeRef;

import tools.jackson.databind.JavaType;
import tools.jackson.databind.json.JsonMapper;

/**
 * Jackson 3 byte-native JSON codec supporting generic {@link TypeRef} payloads.
 */
public final class JacksonPayloadCodecs implements PayloadCodecs {

    private final JsonMapper mapper;

    public JacksonPayloadCodecs(JsonMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper, "mapper");
    }

    @Override
    public PayloadCodec<?> codecFor(TypeRef<?> type) {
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
        };
    }
}
