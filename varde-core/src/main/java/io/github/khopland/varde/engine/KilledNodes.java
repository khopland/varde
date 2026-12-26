package io.github.khopland.varde.engine;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import org.jspecify.annotations.Nullable;

/**
 * Nodes that were debugged on this machine. Whoever stops the program at a breakpoint kills it, and then nobody ends its lease,
 * which is a long one. So each such node leaves a note in the temporary directory, and the next node that starts on this
 * machine ends the leases of those whose process is gone. Nothing depends on it: without a note, the lease runs out.
 */
final class KilledNodes {

    private static final Sql STOP_KILLED = Sql.load("node/stop_killed");
    private static final String SUFFIX = ".node";
    /** For notes about nodes of other databases, where nobody has started a node since. */
    private static final Duration KEEP = Duration.ofDays(1);

    private final VardeEngine engine;
    private final Path directory;
    private @Nullable Path note;

    KilledNodes(VardeEngine engine) {
        this(engine, Path.of(System.getProperty("java.io.tmpdir", ""), "varde-debugged-" + System.getProperty("user.name", "")));
    }

    KilledNodes(VardeEngine engine, Path directory) {
        this.engine = engine;
        this.directory = directory;
    }

    /** This node runs with a long lease from now on. */
    void remember(long id, Instant startedAt) {
        forget();
        ProcessHandle process = ProcessHandle.current();
        Properties node = new Properties();
        node.setProperty("id", Long.toString(id));
        node.setProperty("name", engine.config.nodeName());
        node.setProperty("startedAt", startedAt.toString());
        node.setProperty("pid", Long.toString(process.pid()));
        node.setProperty("processStartedAt", startOf(process));
        try {
            Files.createDirectories(directory);
            Path path = Files.createTempFile(directory, "varde", ".tmp");
            try (var out = Files.newOutputStream(path)) {
                node.store(out, null);
            }
            note = Files.move(path, path.resolveSibling(path.getFileName() + SUFFIX));
        } catch (IOException | RuntimeException e) {
            VardeEngine.log.debug("Could not leave a note about node {}: {}", id, e.toString());
        }
    }

    void forget() {
        Path written = note;
        note = null;
        if (written != null) {
            delete(written);
        }
    }

    /** Ends the leases of nodes whose process on this machine is gone, and puts their tasks back. */
    void takeOver() {
        if (!Files.isDirectory(directory)) {
            return;
        }
        try (DirectoryStream<Path> notes = Files.newDirectoryStream(directory, "*" + SUFFIX)) {
            for (Path path : notes) {
                takeOver(path);
            }
        } catch (IOException | RuntimeException e) {
            VardeEngine.log.debug("Could not look for nodes that were killed in a debugger: {}", e.toString());
        }
    }

    private void takeOver(Path path) throws IOException {
        Properties node = new Properties();
        try (var in = Files.newInputStream(path)) {
            node.load(in);
        } catch (NoSuchFileException e) {
            return; // another node was faster
        }
        if (isRunning(node)) {
            return;
        }
        long id = Long.parseLong(node.getProperty("id"));
        // Another database may have a node with this id, but not one that also started at this microsecond
        boolean ended = !engine.tx.heartbeat(conn -> engine.db.sql(STOP_KILLED).set("node", id).set("name", node.getProperty("name"))
            .set("started_at", Instant.parse(node.getProperty("startedAt"))).list(conn, rs -> rs.getLong(1))).isEmpty();
        if (ended) {
            List<TaskStore.Settled> settled = engine.tx.heartbeat(conn -> engine.tasks.settleNodeless(conn, id));
            engine.afterSettled(settled);
            VardeEngine.log.info("Node {} was killed while it was debugged on this machine. Its {} task(s) run again",
                id, settled.size());
        }
        if (ended || Files.getLastModifiedTime(path).toInstant().isBefore(Instant.now().minus(KEEP))) {
            delete(path);
        }
    }

    private static boolean isRunning(Properties node) {
        Optional<ProcessHandle> process = ProcessHandle.of(Long.parseLong(node.getProperty("pid")));
        return process.isPresent() && startOf(process.get()).equals(node.getProperty("processStartedAt"));
    }

    private static String startOf(ProcessHandle process) {
        return process.info().startInstant().map(Instant::toString).orElse("");
    }

    private static void delete(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException e) {
            VardeEngine.log.debug("Could not delete {}: {}", path, e.toString());
        }
    }
}
