package io.github.khopland.varde.bench.lab;

import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/** One server process of the lab's Postgres. It can crash, start again, and be copied to a standby. */
final class LabServer {

    /** What a standby calls itself. */
    static final String STANDBY = "lab_standby";

    private static final Pattern QUOTED = Pattern.compile("\"([^\"]*)\"");
    /** What a server makes for itself. */
    private static final Set<String> OWN = Set.of("postmaster.pid", "postmaster.opts", "postgresql.auto.conf", "standby.signal", "backup_label");
    /** Directories that a copy gets empty. */
    private static final Set<String> EMPTY = Set.of("pg_wal", "pg_replslot", "pg_stat_tmp");

    private final Path data;
    private final Path log;
    private final int port;
    private final List<String> command;

    private LabServer(Path data, Path log, int port, List<String> command) {
        this.data = data;
        this.log = log;
        this.port = port;
        this.command = command;
    }

    /** One that runs already. It will start again in the way it was started. */
    static LabServer running(Path data, Path log, int port) throws IOException, SQLException {
        String options = Files.readString(data.resolve("postmaster.opts")).strip();
        List<String> command = new ArrayList<>(List.of(options.substring(0, options.indexOf(" \"")).strip()));
        for (Matcher argument = QUOTED.matcher(options); argument.find(); ) {
            command.add(argument.group(1));
        }
        LabServer server = new LabServer(data, log, port, List.copyOf(command));
        try (Connection conn = DriverManager.getConnection(url(port))) {
            if (!server.serves(conn)) {
                throw new IllegalStateException("Another server took port " + port + " first. Run the lab again");
            }
        }
        return server;
    }

    /** Whether the connection leads here. Another process may have taken the port between when it was found free and used. */
    private boolean serves(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SHOW data_directory")) {
            return rs.next() && Path.of(rs.getString(1)).equals(data.toAbsolutePath().normalize());
        }
    }

    int port() {
        return port;
    }

    static String url(int port) {
        return "jdbc:postgresql://127.0.0.1:" + port + "/postgres?user=postgres&ApplicationName=varde-lab";
    }

    void execute(String sql) throws SQLException {
        try (Connection conn = DriverManager.getConnection(url(port)); Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    /** Waits until the condition holds here. */
    void await(String condition) throws SQLException, InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        try (Connection conn = DriverManager.getConnection(url(port)); Statement st = conn.createStatement()) {
            while (true) {
                try (ResultSet rs = st.executeQuery("SELECT " + condition)) {
                    if (rs.next() && rs.getBoolean(1)) {
                        return;
                    }
                }
                if (System.nanoTime() > end) {
                    throw new IllegalStateException("It never came true that " + condition + "; see " + log);
                }
                Thread.sleep(20);
            }
        }
    }

    /** Ends every process of the server at once. What has been committed is recovered from the WAL. */
    void crash() throws IOException, InterruptedException {
        long pid = Long.parseLong(Files.readAllLines(data.resolve("postmaster.pid")).getFirst().strip());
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

    boolean listens() {
        try (Socket ignored = new Socket(InetAddress.getLoopbackAddress(), port)) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    void start() throws IOException, InterruptedException {
        new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())).start();
        long end = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (true) {
            try (Connection conn = DriverManager.getConnection(url(port))) {
                if (serves(conn)) {
                    return;
                }
                if (System.nanoTime() > end) {
                    throw new IllegalStateException("Another server listens on port " + port + ", see " + log);
                }
            } catch (SQLException e) {
                if (System.nanoTime() > end) {
                    throw new IllegalStateException("Postgres did not start, see " + log, e);
                }
            }
            Thread.sleep(20);
        }
    }

    /**
     * Makes and starts a standby that follows this server through the port {@code link}. This does what {@code pg_basebackup}
     * does, which the binaries of the tests come without.
     */
    LabServer standby(Path copy, int link) throws IOException, SQLException, InterruptedException {
        Files.createDirectory(copy, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        try (Connection conn = DriverManager.getConnection(url(port)); Statement st = conn.createStatement()) {
            st.execute("SELECT pg_backup_start('lab', true)");
            copyData(copy);
            try (ResultSet label = st.executeQuery("SELECT labelfile FROM pg_backup_stop(false)")) {
                label.next();
                Files.writeString(copy.resolve("backup_label"), label.getString(1));
            }
        }
        Files.createFile(copy.resolve("standby.signal"));
        Files.writeString(copy.resolve("postgresql.auto.conf"), """
            primary_conninfo = 'host=127.0.0.1 port=%d user=postgres application_name=%s'
            wal_retrieve_retry_interval = '100ms'
            """.formatted(link, STANDBY), StandardOpenOption.CREATE);
        int own;
        try (ServerSocket free = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            own = free.getLocalPort();
        }
        LabServer standby = new LabServer(copy, log.resolveSibling(copy.getFileName() + ".log"), own, command.stream()
            .map(word -> word.equals(data.toString()) ? copy.toString() : word.equals(Integer.toString(port)) ? Integer.toString(own) : word)
            .toList());
        standby.start();
        return standby;
    }

    private void copyData(Path copy) throws IOException {
        try (Stream<Path> files = Files.walk(data)) {
            for (Path file : (Iterable<Path>) files::iterator) {
                Path name = data.relativize(file);
                if (name.toString().isEmpty() || OWN.contains(name.toString())
                        || (name.getNameCount() > 1 && EMPTY.contains(name.getName(0).toString()))) {
                    continue;
                }
                try {
                    Files.copy(file, copy.resolve(name), StandardCopyOption.COPY_ATTRIBUTES);
                } catch (NoSuchFileException e) {
                    // Postgres has removed it meanwhile, as it may during a backup
                }
            }
        }
    }

    /** Removes the files of a server that has crashed for good. */
    void delete() throws IOException {
        try (Stream<Path> files = Files.walk(data)) {
            files.sorted(java.util.Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
        }
    }
}
