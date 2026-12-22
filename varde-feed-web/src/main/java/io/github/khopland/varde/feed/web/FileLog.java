package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

record FileLog(Path file) implements ByteLog {

    @Override
    public byte[] read(long offset, int max) throws IOException {
        long length = length();
        if (offset > length) {
            throw pastTheEnd(offset, this);
        }
        if (offset == length) {
            return new byte[0];
        }
        try (InputStream in = Files.newInputStream(file)) {
            in.skipNBytes(offset);
            return in.readNBytes(max);
        }
    }

    static IllegalStateException pastTheEnd(long offset, ByteLog log) {
        return new IllegalStateException("The cursor, " + offset + ", is past the end of " + log
            + ": was it cut or replaced? Seek the partition to read it again");
    }

    @Override
    public long length() throws IOException {
        return Files.exists(file) ? Files.size(file) : 0;
    }

    @Override
    public String toString() {
        return "File " + file;
    }
}
