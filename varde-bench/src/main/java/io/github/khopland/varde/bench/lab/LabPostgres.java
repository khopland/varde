package io.github.khopland.varde.bench.lab;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;

import org.jspecify.annotations.Nullable;

/**
 * A Postgres of the lab's own, on the binaries that the tests use, that can crash and start again. It may have a standby, which
 * then can take over. Whoever connects goes through one port that leads to the server that takes writes.
 */
final class LabPostgres implements AutoCloseable {

    /** Whether there is a standby, and whether a commit waits for it. */
    enum Standby {
        NONE, ASYNC, SYNC;

        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /** When the standby no longer heard from the server that then crashed. It has taken over without what came in between. */
    record Failover(Instant quietFrom, Instant crashed) {}

    private final Path dir;
    private final EmbeddedPostgres embedded;
    private final Standby mode;
    private final LabNetwork front;
    /** What the standby follows the other server through. */
    private final LabNetwork replication;
    private final LabServer first;
    private final List<Failover> failovers = Collections.synchronizedList(new ArrayList<>());
    private volatile LabServer primary;
    private volatile @Nullable LabServer standby;
    private int copies;
    private volatile boolean up = true;

    private LabPostgres(Path dir, EmbeddedPostgres embedded, LabServer first, Standby mode) throws IOException {
        this.dir = dir;
        this.embedded = embedded;
        this.first = first;
        this.primary = first;
        this.mode = mode;
        this.front = new LabNetwork(first.port());
        this.replication = new LabNetwork(first.port());
    }

    static LabPostgres start(Path dir, Standby mode) throws IOException, SQLException, InterruptedException {
        Path data = dir.resolve("postgres");
        EmbeddedPostgres embedded = EmbeddedPostgres.builder()
            .setDataDirectory(data)
            .setCleanDataDirectory(false)
            .setServerConfig("max_connections", "200")
            .setServerConfig("fsync", "off") // it is Postgres that crashes here, not the machine
            .setServerConfig("synchronous_commit", "on")
            .setServerConfig("wal_keep_size", "1GB") // so that a new standby finds what was written while it was made
            .start();
        LabServer first;
        try {
            first = LabServer.running(data, dir.resolve("postgres.log"), embedded.getPort());
        } catch (IOException | SQLException | RuntimeException e) {
            embedded.close();
            throw e;
        }
        LabPostgres postgres = new LabPostgres(dir, embedded, first, mode);
        postgres.addStandby();
        return postgres;
    }

    int port() {
        return front.port();
    }

    boolean isUp() {
        return up;
    }

    List<Failover> failovers() {
        return List.copyOf(failovers);
    }

    String url(int throughPort) {
        return LabServer.url(throughPort);
    }

    Connection connect() throws SQLException {
        return DriverManager.getConnection(url(port()));
    }

    void crash() throws IOException, InterruptedException {
        up = false;
        primary.crash();
    }

    void startAgain() throws IOException, InterruptedException {
        primary.start();
        up = true;
    }

    /**
     * The standby loses touch for a moment, the server crashes, and the standby takes over. Clients get to it from the start, as
     * behind a name that already leads there, so for {@code readOnlyMs} it refuses what they write.
     */
    void failOver(long quietMs, long readOnlyMs) throws IOException, SQLException, InterruptedException {
        LabServer next = standby;
        if (next == null) {
            throw new IllegalStateException("There is no standby");
        }
        Instant quietFrom = Instant.now();
        replication.silent(true);
        Thread.sleep(quietMs);
        crash();
        failovers.add(new Failover(quietFrom, Instant.now()));
        replication.cut(); // and with it what was on its way
        replication.heal();
        front.to(next.port());
        Thread.sleep(readOnlyMs);
        next.execute("SELECT pg_promote()");
        next.await("NOT pg_is_in_recovery()");
        LabServer before = primary;
        primary = next;
        standby = null;
        up = true;
        if (before != first) {
            before.delete();
        }
    }

    /** Waits until the standby has all. With a synchronous one, commits wait for it from then on. */
    void addStandby() throws IOException, SQLException, InterruptedException {
        if (mode == Standby.NONE || standby != null) {
            return;
        }
        replication.to(primary.port());
        standby = primary.standby(dir.resolve("standby-" + ++copies), replication.port());
        if (mode == Standby.SYNC) {
            primary.execute("ALTER SYSTEM SET synchronous_standby_names = '" + LabServer.STANDBY + "'");
            primary.execute("SELECT pg_reload_conf()");
        }
        primary.await("count(*) = 1 FROM pg_stat_replication WHERE application_name = '" + LabServer.STANDBY + "' AND sync_state = '" + mode
            + "' AND state = 'streaming' AND pg_wal_lsn_diff(pg_current_wal_lsn(), flush_lsn) < 1000000");
    }

    @Override
    public void close() throws IOException {
        front.close();
        replication.close();
        try {
            for (LabServer server : new @Nullable LabServer[] {standby, primary}) {
                if (server != null && server != first && server.listens()) {
                    server.crash();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (first.listens()) {
            embedded.close();
        }
    }
}
