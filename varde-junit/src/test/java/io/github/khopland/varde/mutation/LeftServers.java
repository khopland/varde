package io.github.khopland.varde.mutation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Stops the Postgres servers of test JVMs that were killed because a change made them hang. The embedded Postgres does so by
 * itself after ten minutes, which would be too many servers. Its JVM holds a lock on a file in the data directory. PIT also
 * ends JVMs that are done without waiting for their shutdown hooks, so almost every one of them can leave a server behind.
 *
 * <p>It never kills a server the hard way. That would leave the server's shared memory segment behind, and macOS has only 32 for
 * the whole machine: once they are gone, no Postgres starts anymore, and every change looks as if a test had noticed it.
 */
final class LeftServers implements AutoCloseable {

    private final Path tmp;
    private final ScheduledExecutorService every = Executors.newSingleThreadScheduledExecutor();

    /** Looks for them in {@code tmp}, the {@code java.io.tmpdir} of the test JVMs. */
    LeftServers(Path tmp) {
        this.tmp = tmp;
        every.scheduleWithFixedDelay(() -> stopAll(2_000), 1, 1, TimeUnit.SECONDS);
        Runtime.getRuntime().addShutdownHook(new Thread(this::stopRun)); // for a run that is cut short
    }

    /**
     * For test JVMs whose servers this stops. They leave the deleting to it as well: a file that is gone before the embedded
     * Postgres gets to it ends its cleanup with an empty directory, which looks as if initdb had failed.
     */
    static List<String> jvmArgs(Path tmp) {
        return List.of("-Djava.io.tmpdir=" + tmp, "-Dot.epg.working-dir=" + Path.of(System.getProperty("java.io.tmpdir"), "embedded-pg"),
            "-Dot.epg.no-cleanup=true");
    }

    /** Ends the JVMs that still run tests, and then their servers. */
    private void stopRun() {
        List<ProcessHandle> running = ProcessHandle.current().descendants().toList();
        running.forEach(ProcessHandle::destroy);
        running.forEach(process -> process.onExit().completeOnTimeout(process, 10, TimeUnit.SECONDS).join());
        close();
    }

    /** How often Postgres could not start: initdb then empties the data directory. What tests say about a change is void then. */
    synchronized long failedStarts() throws IOException {
        try (Stream<Path> dirs = Files.list(tmp)) {
            return dirs.filter(LeftServers::isData).filter(dir -> Objects.requireNonNull(dir.toFile().list()).length == 0).count();
        }
    }

    /** Says so if Postgres could not start. */
    boolean sawFailedStarts() throws IOException {
        long failed = failedStarts();
        if (failed > 0) {
            System.out.printf("%nPostgres could not start %d times, so tests failed for another reason than the change, and these results "
                + "mean nothing.%nOn macOS, look for shared memory that nobody uses anymore: ipcs -m -a%n", failed);
        }
        return failed > 0;
    }

    private static boolean isData(Path dir) {
        return dir.getFileName().toString().startsWith("epg");
    }

    @Override
    public void close() {
        every.shutdownNow();
        every.close();
        stopAll(0);
    }

    private synchronized void stopAll(long minAgeMs) {
        List<Path> left = new ArrayList<>();
        for (Path dir : Files.isDirectory(tmp) ? dataDirs() : List.<Path>of()) {
            tryTo(dir, () -> {
                Path lock = dir.resolve("epg-lock");
                if (Files.exists(lock) && System.currentTimeMillis() - Files.getLastModifiedTime(lock).toMillis() >= minAgeMs && isLeft(lock)) {
                    stop(dir);
                    left.add(dir);
                }
            });
        }
        left.forEach(dir -> tryTo(dir, () -> delete(dir))); // takes a while, and the servers should go first
    }

    private List<Path> dataDirs() {
        try (Stream<Path> dirs = Files.list(tmp)) {
            return dirs.filter(LeftServers::isData).toList();
        } catch (IOException | UncheckedIOException e) {
            System.err.println("Could not look for servers that were left running: " + e);
            return List.of();
        }
    }

    private interface Step {
        void run() throws IOException;
    }

    /** What goes wrong with one must not end the search for the others: its JVM may delete the same directory just then. */
    private static void tryTo(Path dir, Step step) {
        try {
            step.run();
        } catch (NoSuchFileException e) {
            // its JVM was faster
        } catch (IOException | RuntimeException e) {
            System.err.println("Could not clean up the server in " + dir + ": " + e);
        }
    }

    private static boolean isLeft(Path lock) throws IOException {
        try (FileChannel channel = FileChannel.open(lock, StandardOpenOption.WRITE); FileLock held = channel.tryLock()) {
            return held != null;
        }
    }

    private static void stop(Path dir) throws IOException {
        Path pid = dir.resolve("postmaster.pid");
        if (Files.exists(pid)) {
            String id = Files.readAllLines(pid).getFirst().strip();
            ProcessHandle server = ProcessHandle.of(Long.parseLong(id)).orElse(null);
            // Another process may have the id by now
            if (server != null && server.info().command().orElse("").endsWith("postgres")) {
                new ProcessBuilder("kill", "-QUIT", id).inheritIO().start().onExit().join(); // "immediate shutdown"
                server.onExit().completeOnTimeout(server, 20, TimeUnit.SECONDS).join();
                if (server.isAlive()) {
                    throw new IOException("Postgres " + id + " in " + dir + " does not stop");
                }
            }
        }
    }

    static void delete(Path dir) throws IOException {
        try (Stream<Path> files = Files.walk(dir)) {
            for (Path file : files.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(file);
            }
        }
    }
}
