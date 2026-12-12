package io.github.khopland.varde.feed.source;

import java.util.Objects;
import java.util.function.Function;

/**
 * Encodes and decodes a {@link CursorSource}'s cursor to and from text stored in Postgres.
 *
 * @param <C> cursor type
 */
public interface CursorCodec<C> {

    /** Maximum length in characters of an encoded cursor. */
    int MAX_LENGTH = 65_536;

    String encode(C cursor);

    C decode(String text);

    static CursorCodec<String> text() {
        return new CursorCodec<>() {
            @Override
            public String encode(String cursor) {
                return Objects.requireNonNull(cursor, "cursor");
            }

            @Override
            public String decode(String text) {
                return Objects.requireNonNull(text, "text");
            }
        };
    }

    static CursorCodec<Long> number() {
        return new CursorCodec<>() {
            @Override
            public String encode(Long cursor) {
                return Long.toString(Objects.requireNonNull(cursor, "cursor"));
            }

            @Override
            public Long decode(String text) {
                try {
                    return Long.parseLong(Objects.requireNonNull(text, "text"));
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid numeric cursor: '" + text + "'", e);
                }
            }
        };
    }

    static <C> CursorCodec<C> of(Function<C, String> encode, Function<String, C> decode) {
        Objects.requireNonNull(encode, "encode");
        Objects.requireNonNull(decode, "decode");
        return new CursorCodec<>() {
            @Override
            public String encode(C cursor) {
                return Objects.requireNonNull(encode.apply(Objects.requireNonNull(cursor, "cursor")), "encoded cursor");
            }

            @Override
            public C decode(String text) {
                return Objects.requireNonNull(decode.apply(Objects.requireNonNull(text, "text")), "decoded cursor");
            }
        };
    }
}
