package io.github.khopland.varde;

import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Random;

import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CompressingPayloadCodecsTest {

    private static final String LARGE = "order line, ".repeat(500);

    @SuppressWarnings("unchecked")
    private static <T> PayloadCodec<T> codec(PayloadCodecs codecs, Class<T> type) {
        return (PayloadCodec<T>) codecs.codecFor(TypeRef.of(type));
    }

    @Test
    void compressesLargePayloadsAndRoundTrips() {
        PayloadCodec<String> codec = codec(CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).build(), String.class);

        byte[] stored = codec.encode(LARGE);

        assertThat(codec.contentType()).isEqualTo("text+gzip");
        assertThat(CompressingPayloadCodecs.isGzip(stored)).isTrue();
        assertThat(stored.length).isLessThan(LARGE.length() / 10);
        assertThat(codec.decode(stored)).isEqualTo(LARGE);
        assertThat(new String(CompressingPayloadCodecs.decompress(stored), StandardCharsets.UTF_8)).isEqualTo(LARGE);
    }

    @Test
    void leavesSmallAndIncompressiblePayloadsAsTheyAre() {
        PayloadCodec<String> codec = codec(CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).minSize(64).build(), String.class);

        byte[] small = codec.encode("hello");
        assertThat(small).isEqualTo("hello".getBytes(StandardCharsets.UTF_8));
        assertThat(codec.decode(small)).isEqualTo("hello");

        StringBuilder noise = new StringBuilder();
        Random random = new Random(42);
        for (int i = 0; i < 80; i++) {
            noise.append((char) ('!' + random.nextInt(90)));
        }
        byte[] raw = noise.toString().getBytes(StandardCharsets.UTF_8);
        assertThat(codec.encode(noise.toString())).isEqualTo(raw);
    }

    @Test
    void decodesRowsWrittenBeforeCompressionWasTurnedOn() {
        PayloadCodec<String> plain = PayloadCodecs.STRING_CODEC;
        PayloadCodec<String> codec = codec(CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).minSize(0).build(), String.class);

        assertThat(codec.decode(plain.encode(LARGE))).isEqualTo(LARGE);
    }

    @Test
    void wrapsJacksonJsonAndKeepsItsContentType() {
        JacksonPayloadCodecs jackson = new JacksonPayloadCodecs(JsonMapper.builder().build());
        PayloadCodecs codecs = CompressingPayloadCodecs.wrap(jackson).minSize(0).build();
        @SuppressWarnings("unchecked")
        PayloadCodec<Object> codec = (PayloadCodec<Object>) codecs.codecFor(TypeRef.of(Map.class));
        Map<String, Object> order = Map.of("id", 42, "lines", List.of(LARGE));

        byte[] stored = codec.encode(order);

        assertThat(codec.contentType()).isEqualTo("json+gzip");
        assertThat(codec.decode(stored)).isEqualTo(order);
    }

    @Test
    void skipsBytesAndVoidUnlessAskedAndPassesUnknownTypesThrough() {
        PayloadCodecs defaults = CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).minSize(0).build();
        assertThat(defaults.codecFor(TypeRef.of(byte[].class))).isSameAs(PayloadCodecs.BYTES_CODEC);
        assertThat(defaults.codecFor(TypeRef.of(Void.class))).isSameAs(PayloadCodecs.VOID_CODEC);
        assertThat(defaults.codecFor(TypeRef.of(Integer.class))).isNull();

        PayloadCodecs all = CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).minSize(0).appliesTo(_ -> true).build();
        PayloadCodec<byte[]> bytes = codec(all, byte[].class);
        assertThat(bytes.contentType()).isEqualTo("bin+gzip");
        byte[] zeros = new byte[4096];
        assertThat(bytes.decode(bytes.encode(zeros))).isEqualTo(zeros);
    }

    @Test
    void binaryOutputThatLooksLikeGzipIsAlwaysCompressedSoItDecodesBack() {
        PayloadCodecs all = CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).appliesTo(_ -> true).build();
        PayloadCodec<byte[]> bytes = codec(all, byte[].class);
        byte[] lookalike = {0x1f, (byte) 0x8b, 8, 1, 2, 3};

        byte[] stored = bytes.encode(lookalike);

        assertThat(stored).isNotEqualTo(lookalike);
        assertThat(bytes.decode(stored)).isEqualTo(lookalike);
    }

    @Test
    void refusesToExpandPastTheLimit() {
        PayloadCodec<String> writer = codec(CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).build(), String.class);
        PayloadCodec<String> reader = codec(CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).maxDecompressedSize(1000).build(), String.class);

        byte[] stored = writer.encode(LARGE);

        assertThatThrownBy(() -> reader.decode(stored)).isInstanceOf(VardeException.class).hasMessageContaining("1000");
        assertThatThrownBy(() -> reader.decode(new byte[] {0x1f, (byte) 0x8b, 8, 0, 0}))
            .isInstanceOf(UncheckedIOException.class);
    }

    @Test
    void rejectsBadSettings() {
        assertThatThrownBy(() -> CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).minSize(-1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).level(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).level(10)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CompressingPayloadCodecs.wrap(PayloadCodecs.builtIn()).maxDecompressedSize(0)).isInstanceOf(IllegalArgumentException.class);
    }
}
