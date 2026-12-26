package io.github.khopland.varde.engine;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadUpcaster;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/** Stores the version of a payload in its content type, and turns older versions into the current one. Internal. */
public final class VersionedCodec<T> implements PayloadCodec<T> {

    /** An older version, and how to get from it to the next. */
    public record Old(int version, PayloadCodec<?> codec, PayloadUpcaster<?, ?> upcaster) {}

    private static final String VERSION = ";v=";

    private final PayloadCodec<T> codec;
    private final List<Old> old;
    private final int current;
    private final String contentType;

    /** {@code old} has the versions in order, without gaps, up to the one before that of {@code codec}. */
    public VersionedCodec(PayloadCodec<T> codec, List<Old> old) {
        this.codec = codec;
        this.old = List.copyOf(old);
        this.current = old.getLast().version + 1;
        if (codec.contentType().contains(VERSION)) {
            throw new IllegalArgumentException("The content type '" + codec.contentType() + "' of "
                + codec.getClass().getName() + " has a version already, so its payloads can't have upcasters");
        }
        this.contentType = codec.contentType() + VERSION + current;
    }

    /** {@code contentType} without a version: {@code json} for {@code json;v=3}. */
    public static String format(String contentType) {
        int at = contentType.lastIndexOf(VERSION);
        return at < 0 ? contentType : contentType.substring(0, at);
    }

    /** Throws if a payload has a version, and {@code codec} knows of none: a newer node has pushed it. */
    static void checkUnversioned(PayloadCodec<?> codec, String contentType) {
        if (contentType.contains(VERSION) && !(codec instanceof VersionedCodec) && !codec.contentType().contains(VERSION)) {
            throw new IllegalArgumentException("The payload is '" + contentType + "', and this node has no upcasters for the topic");
        }
    }

    @Override
    public String contentType() {
        return contentType;
    }

    @Override
    public byte[] encode(T payload) {
        return codec.encode(payload);
    }

    @Override
    public @Nullable T decode(byte[] bytes) {
        return codec.decode(bytes, codec.contentType());
    }

    @Override
    public @Nullable T decode(byte[] bytes, String stored) {
        if (stored.equals(contentType)) {
            return decode(bytes);
        }
        int at = stored.lastIndexOf(VERSION);
        String format = format(stored);
        int version = at < 0 ? 1 : version(stored, at + VERSION.length());
        if (version == current) {
            return codec.decode(bytes, format);
        }
        int first = old.getFirst().version;
        if (version > current || version < first) {
            throw new IllegalArgumentException("The payload has version " + version + ", and this node reads "
                + first + " to " + current);
        }
        return upcast(bytes, format, version - first);
    }

    private static int version(String stored, int from) {
        try {
            return Integer.parseInt(stored, from, stored.length(), 10);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("The content type '" + stored + "' has no valid version", e);
        }
    }

    @SuppressWarnings("unchecked") // PayloadUpcasters has checked that each step gives what the next one takes
    private @Nullable T upcast(byte[] bytes, String format, int from) {
        Object value = old.get(from).codec.decode(bytes, format);
        for (Old step : old.subList(from, old.size())) {
            if (value == null) {
                return null;
            }
            value = Objects.requireNonNull(((PayloadUpcaster<Object, Object>) step.upcaster).upcast(value),
                () -> "The upcaster from version " + step.version + " returned null");
        }
        return (T) value;
    }
}
