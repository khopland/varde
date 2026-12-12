package io.github.khopland.varde;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.zip.Deflater;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import org.jspecify.annotations.Nullable;

/**
 * Gzips the payloads another {@link PayloadCodecs} encodes, so large JSON or text payloads take less room
 * in {@code varde.task_body} (and in WAL, backups and replicas).
 *
 * <pre>{@code
 * Varde.builder(dataSource)
 *     .codecs(CompressingPayloadCodecs.wrap(new JacksonPayloadCodecs(mapper))
 *         .minSize(1024)          // leave payloads under 1 KiB as they are (default)
 *         .build())
 * }</pre>
 *
 * <p>A payload is compressed only when its encoding is at least {@link Builder#minSize} bytes and gzip makes it
 * smaller; otherwise it is stored as the wrapped codec wrote it. Decoding tells the two apart by the gzip magic
 * bytes ({@code 1f 8b 08}), so rows written before compression was turned on, or after it is turned off again
 * (decode with this codec until those rows are gone), still decode. Text and JSON can never start with those
 * bytes ({@code 8b} cannot follow {@code 1f} in UTF-8); a binary codec whose output can is compressed
 * regardless of size, so new rows stay unambiguous.
 *
 * <p>The stored content type is the wrapped codec's plus {@code +gzip} (e.g. {@code json+gzip}), so SQL or
 * admin readers of raw payloads know to call {@link #decompress(byte[])} first. {@code byte[]} and
 * {@code Void} payloads are not wrapped by default ({@code byte[]} is often already compressed or encrypted,
 * for example {@code varde-crypto} envelopes); change that with {@link Builder#appliesTo}.
 */
public final class CompressingPayloadCodecs implements PayloadCodecs {

    /** Suffix added to the wrapped codec's content type. */
    public static final String CONTENT_TYPE_SUFFIX = "+gzip";

    /** Default {@link Builder#minSize}: 1 KiB. */
    public static final int DEFAULT_MIN_SIZE = 1024;

    /** Default {@link Builder#maxDecompressedSize}: 64 MiB. */
    public static final int DEFAULT_MAX_DECOMPRESSED_SIZE = 64 * 1024 * 1024;

    private final PayloadCodecs delegate;
    private final int minSize;
    private final int level;
    private final int maxDecompressedSize;
    private final Predicate<TypeRef<?>> appliesTo;

    private CompressingPayloadCodecs(Builder builder) {
        this.delegate = builder.delegate;
        this.minSize = builder.minSize;
        this.level = builder.level;
        this.maxDecompressedSize = builder.maxDecompressedSize;
        this.appliesTo = builder.appliesTo;
    }

    /** Starts a compressing wrapper around {@code delegate}. */
    public static Builder wrap(PayloadCodecs delegate) {
        return new Builder(delegate);
    }

    @Override
    public @Nullable PayloadCodec<?> codecFor(TypeRef<?> type) {
        PayloadCodec<?> codec = delegate.codecFor(type);
        if (codec == null || !appliesTo.test(type)) {
            return codec;
        }
        return compressing(codec);
    }

    private <T> PayloadCodec<T> compressing(PayloadCodec<T> codec) {
        String contentType = codec.contentType() + CONTENT_TYPE_SUFFIX;
        return new PayloadCodec<>() {
            @Override
            public String contentType() {
                return contentType;
            }

            @Override
            public byte[] encode(T payload) {
                byte[] raw = codec.encode(payload);
                boolean ambiguous = isGzip(raw);
                if (raw.length < minSize && !ambiguous) {
                    return raw;
                }
                byte[] zipped = gzip(raw, level);
                return zipped.length < raw.length || ambiguous ? zipped : raw;
            }

            @Override
            public @Nullable T decode(byte[] bytes) {
                return codec.decode(isGzip(bytes) ? gunzip(bytes, maxDecompressedSize) : bytes);
            }

            @Override
            public String toString() {
                return "Compressing(" + codec + ")";
            }
        };
    }

    /**
     * The bytes a wrapped codec wrote: gunzips a compressed payload and returns any other unchanged. For
     * reading raw payloads from admin APIs or SQL.
     */
    public static byte[] decompress(byte[] payload) {
        Objects.requireNonNull(payload, "payload");
        return isGzip(payload) ? gunzip(payload, Integer.MAX_VALUE - 8) : payload;
    }

    /** True when {@code bytes} starts with the gzip magic and deflate method ({@code 1f 8b 08}). */
    static boolean isGzip(byte[] bytes) {
        return bytes.length >= 3 && bytes[0] == (byte) 0x1f && bytes[1] == (byte) 0x8b && bytes[2] == 8;
    }

    private static byte[] gzip(byte[] raw, int level) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.max(64, raw.length / 4));
        try (GZIPOutputStream gz = new LeveledGzipOutputStream(out, level)) {
            gz.write(raw);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }

    private static byte[] gunzip(byte[] zipped, int maxSize) {
        try (InputStream in = new GZIPInputStream(new ByteArrayInputStream(zipped), 8192)) {
            ByteArrayOutputStream out = new ByteArrayOutputStream(Math.max(256, zipped.length * 4));
            byte[] buf = new byte[8192];
            long total = 0;
            int n;
            while ((n = in.read(buf)) > 0) {
                total += n;
                if (total > maxSize) {
                    throw new VardeException("Compressed payload expands past " + maxSize + " bytes");
                }
                out.write(buf, 0, n);
            }
            return out.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("Corrupt gzip payload", e);
        }
    }

    private static final class LeveledGzipOutputStream extends GZIPOutputStream {
        LeveledGzipOutputStream(ByteArrayOutputStream out, int level) throws IOException {
            super(out, 8192);
            def.setLevel(level);
        }
    }

    public static final class Builder {
        private final PayloadCodecs delegate;
        private int minSize = DEFAULT_MIN_SIZE;
        private int level = Deflater.DEFAULT_COMPRESSION;
        private int maxDecompressedSize = DEFAULT_MAX_DECOMPRESSED_SIZE;
        private Predicate<TypeRef<?>> appliesTo = type -> type.type() != byte[].class && type.type() != Void.class;

        private Builder(PayloadCodecs delegate) {
            this.delegate = Objects.requireNonNull(delegate, "delegate");
        }

        /** Payloads whose encoding is shorter than this are stored uncompressed (default 1 KiB; 0 compresses all). */
        public Builder minSize(int bytes) {
            if (bytes < 0) {
                throw new IllegalArgumentException("minSize must be >= 0");
            }
            this.minSize = bytes;
            return this;
        }

        /** Deflate level, 1 (fastest) to 9 (smallest); default {@link Deflater#DEFAULT_COMPRESSION} (6). */
        public Builder level(int level) {
            if (level != Deflater.DEFAULT_COMPRESSION && (level < Deflater.BEST_SPEED || level > Deflater.BEST_COMPRESSION)) {
                throw new IllegalArgumentException("level must be 1..9");
            }
            this.level = level;
            return this;
        }

        /** Decoding fails rather than expand a payload past this many bytes (default 64 MiB). */
        public Builder maxDecompressedSize(int bytes) {
            if (bytes < 1) {
                throw new IllegalArgumentException("maxDecompressedSize must be >= 1");
            }
            this.maxDecompressedSize = bytes;
            return this;
        }

        /** Which payload types to compress (default: all but {@code byte[]} and {@code Void}). */
        public Builder appliesTo(Predicate<TypeRef<?>> appliesTo) {
            this.appliesTo = Objects.requireNonNull(appliesTo, "appliesTo");
            return this;
        }

        public CompressingPayloadCodecs build() {
            return new CompressingPayloadCodecs(this);
        }
    }
}
