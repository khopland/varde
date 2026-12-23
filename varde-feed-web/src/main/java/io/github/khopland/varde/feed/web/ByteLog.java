package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.nio.file.Path;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Bytes appended to, that a {@link LogSource} reads its records from: a {@linkplain #file file}, an {@linkplain #http address}
 * read by range, or whatever else can be read from an offset, such as an object store. Its {@code toString()}
 * describes it to operators, so leave out secrets.
 */
@Experimental
public interface ByteLog extends AutoCloseable {

    /**
     * At most {@code max} bytes from {@code offset}: fewer only where the log ends now, and none at its end.
     *
     * @throws IllegalStateException if the offset is past the log's end, as after it was cut or replaced
     */
    byte[] read(long offset, int max) throws Exception;

    /** How long the log is now, in bytes. */
    long length() throws Exception;

    @Override
    default void close() {}

    /** A file. One that doesn't exist yet is an empty log. */
    static ByteLog file(Path file) {
        return new FileLog(file);
    }

    /**
     * An address read by range ({@code Range: bytes=<offset>-<end>}), as any static file server, CDN or object store serves
     * a file. A server that ignores the range and sends the whole file is read too, but each read then downloads all before
     * the offset.
     */
    static ByteLog http(String address, HttpOption... http) {
        return new HttpByteLog(URI.create(address), new Http(http));
    }
}
