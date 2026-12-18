package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Files as logs, one per partition. */
final class FileLog implements ByteLog {

    private final Map<String, Path> files;
    private final List<String> partitions;

    FileLog(Map<String, Path> files) {
        if (files.isEmpty()) {
            throw new IllegalArgumentException("A log has at least one file");
        }
        Map<String, Path> copy = new LinkedHashMap<>();
        files.forEach((partition, file) -> copy.put(Objects.requireNonNull(partition, "partition"), Objects.requireNonNull(file, "file")));
        this.files = copy;
        this.partitions = List.copyOf(copy.keySet());
    }

    @Override
    public String description() {
        return Describe.files(files.values());
    }

    @Override
    public List<String> partitions() {
        return partitions;
    }

    @Override
    public byte[] read(String partition, long offset, int max) throws IOException {
        Path file = file(partition);
        LogSource.checkOffset(offset);
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
            long size = channel.size();
            if (offset > size) {
                throw new IllegalStateException("The cursor, " + offset + ", is past the end of " + file + ", " + size
                    + " bytes: was it cut or replaced? Seek partition " + partition + " to read it again");
            }
            ByteBuffer buffer = ByteBuffer.allocate((int) Math.min(max, size - offset));
            long position = offset;
            while (buffer.hasRemaining()) {
                int read = channel.read(buffer, position);
                if (read < 0) {
                    break;
                }
                position += read;
            }
            return buffer.position() == buffer.capacity() ? buffer.array() : Arrays.copyOf(buffer.array(), buffer.position());
        } catch (NoSuchFileException e) {
            if (offset > 0) {
                throw new IllegalStateException(file + " is gone, but partition " + partition + " was read to " + offset
                    + ": was it replaced? Seek the partition to read it again", e);
            }
            return new byte[0];
        }
    }

    @Override
    public long length(String partition) throws IOException {
        Path file = file(partition);
        return Files.exists(file) ? Files.size(file) : 0;
    }

    private Path file(String partition) {
        Path file = files.get(partition);
        if (file == null) {
            throw new IllegalArgumentException("No file is read as partition '" + partition + "', only " + partitions);
        }
        return file;
    }

    @Override
    public String toString() {
        return "ByteLog.files" + files;
    }
}
