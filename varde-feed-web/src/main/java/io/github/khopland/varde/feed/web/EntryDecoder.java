package io.github.khopland.varde.feed.web;

import java.nio.charset.StandardCharsets;

import tools.jackson.databind.json.JsonMapper;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * What a framed record of a {@link LogSource} becomes: text, a parsed JSON value, a protobuf
 * message. A record that can't be decoded fails its read, which is retried with backoff, so the
 * partition stops at it until it is fixed or an operator seeks past it.
 *
 * @param <E> what a record becomes
 */
@Experimental
@FunctionalInterface
public interface EntryDecoder<E> {

    /** Decodes a record's bytes, without its framing. */
    E decode(byte[] record) throws Exception;

    /** Records as UTF-8 text. */
    static EntryDecoder<String> text() {
        return record -> new String(record, StandardCharsets.UTF_8);
    }

    /** Records as JSON values, read with Jackson's shared mapper. */
    static <E> EntryDecoder<E> json(Class<E> type) {
        return record -> JsonMapper.shared().readValue(record, type);
    }
}
