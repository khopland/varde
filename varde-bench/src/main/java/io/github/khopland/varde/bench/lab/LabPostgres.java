package io.github.khopland.varde.bench.lab;

import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;

/** A Postgres of the lab's own, on the binaries that the tests use, that can crash and start again. */
final class LabPostgres implements AutoCloseable {

    private static final Pattern QUOTED = Pattern.compile("\"([^\"]*)\"");

    private final Path data;
    private final Path log;
    private final EmbeddedPostgres postgres;
    /** What started it the first time, so that it starts again in the same way. */
    private final List<String> command;
    private final int port;
    private volatile boolean up = true;

    private LabPostgres(Path data, Path log, EmbeddedPostgres postgres) throws IOException {
        this.data = data;
        this.log = log;
        this.postgres = postgres;
        this.port = postgres.getPort();
        String options = Files.readString(data.resolve("postmaster.opts")).strip();
        List<String> words = new ArrayList<>(List.of(options.substring(0, options.indexOf(" \"")).strip()));
        for (Matcher argument = QUOTED.matcher(options); argument.find(); ) {
            words.add(argument.group(1));
        }
        this.command = List.copyOf(words);
    }

    static LabPostgres start(Path dir) throws IOException {
        Path data = dir.resolve("postgres");
        EmbeddedPostgres postgres = EmbeddedPostgres.builder()
            .setDataDirectory(data)
            .setCleanDataDirectory(false)
            .setServerConfig("max_connections", "200")
            .setServerConfig("fsync", "off") // it is Postgres that crashes here, not the machine
            .setServerConfig("synchronous_commit", "on")
            .start();
        return new LabPostgres(data, dir.resolve("postgres.log"), postgres);
    }

    int port() {
        return port;
    }

    boolean isUp() {
        return up;
    }

    String url(int throughPort) {
        return "jdbc:postgresql://127.0.0.1:" + throughPort + "/postgres?user=postgres&ApplicationName=varde-lab";
    }

    Connection connect() throws SQLException {
        return DriverManager.getConnection(url(port));
    }

    /** Ends every process of the server at once. What has been committed is recovered from the WAL. */
    void crash() throws IOException, InterruptedException {
        long pid = Long.parseLong(Files.readAllLines(data.resolve("postmaster.pid")).getFirst().strip());
        up = false;
        Signals.send("QUIT", pid);
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (listens()) { // Not whether the process lives: one that has died stays in the list until its parent has asked
            if (System.nanoTime() > end) {
                throw new IllegalStateException("Postgres did not crash");
            }
            Thread.sleep(5);
        }
        Files.deleteIfExists(data.resolve("postmaster.pid"));
    }

    private boolean listens() {
        try (Socket ignored = new Socket(InetAddress.getLoopbackAddress(), port)) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    void startAgain() throws IOException, InterruptedException {
        new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())).start();
        awaitReady(Duration.ofSeconds(60));
        up = true;
    }

    private void awaitReady(Duration limit) throws InterruptedException {
        long end = System.nanoTime() + limit.toNanos();
        while (true) {
            try (Connection conn = connect()) {
                if (conn.isValid(5)) {
                    return;
                }
            } catch (SQLException e) {
                if (System.nanoTime() > end) {
                    throw new IllegalStateException("Postgres did not come back, see " + log, e);
                }
            }
            Thread.sleep(20);
        }
    }

    @Override
    public void close() throws IOException {
        postgres.close();
    }
}
