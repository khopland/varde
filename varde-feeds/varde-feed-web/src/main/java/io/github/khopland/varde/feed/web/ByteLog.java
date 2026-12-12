package io.github.khopland.varde.feed.web;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.feed.source.FeedSource;

/**
 * Bytes appended to, one run of them per partition, that a {@link LogSource} reads its records
 * from: a file ({@link #file}), an object read by HTTP range ({@link HttpByteLog}), or whatever
 * else can be read from an offset, such as an object store.
 */
public interface ByteLog {

    /** The partitions, one log each; asked as a source's are. One, {@value FeedSource#SINGLE}, unless overridden. */
    default List<String> partitions() throws Exception {
        return List.of(FeedSource.SINGLE);
    }

    /**
     * At most {@code max} bytes of a partition's log from {@code offset}: fewer only where the log
     * ends now, and none at its end.
     *
     * @throws IllegalStateException if the offset is past the log's end, as after it was cut or replaced
     */
    byte[] read(String partition, long offset, int max) throws Exception;

    /** How long a partition's log is now, in bytes. */
    long length(String partition) throws Exception;

    /** What it is, for operators, as a source's {@link FeedSource#description()}: its class's simple name unless overridden. */
    default String description() {
        return getClass().getSimpleName();
    }

    /** Opens what reading needs on a node; see {@link FeedSource#open()}. */
    default void open() throws Exception {
    }

    /** Closes what {@link #open} opened. */
    default void close() throws Exception {
    }

    /** One file, the partition {@value FeedSource#SINGLE}. A file that doesn't exist yet is an empty log. */
    static ByteLog file(Path file) {
        return files(Map.of(FeedSource.SINGLE, Objects.requireNonNull(file, "file")));
    }

    /** Files, each the partition it is named by here. A file that doesn't exist yet is an empty log. */
    static ByteLog files(Map<String, Path> files) {
        return new FileLog(files);
    }
}
