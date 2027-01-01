package io.github.khopland.varde.mutation;

import static org.assertj.core.api.Assertions.assertThat;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LeftServersTest {

    /** Starts a server and dies without stopping it, like a test JVM that PIT gives up on, or after it with "close". */
    static final class Dies {
        public static void main(String[] args) throws Exception {
            EmbeddedPostgres server = EmbeddedPostgres.start();
            System.out.println(server.getPort());
            if (args.length > 0) {
                server.close();
            }
            Runtime.getRuntime().halt(0);
        }
    }

    /** The directory of such a server. One may fail to start when the server of another test takes its port first. */
    private static Path leaveServer(Path parent, String... args) throws Exception {
        String output = "";
        for (int i = 0; i < 3; i++) {
            Path tmp = Files.createDirectory(parent.resolve("run" + i));
            Path log = parent.resolve("run" + i + ".log");
            List<String> command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString()));
            command.addAll(LeftServers.jvmArgs(tmp));
            command.addAll(List.of("-cp", System.getProperty("java.class.path"), Dies.class.getName()));
            command.addAll(List.of(args));
            Process jvm = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
            assertThat(jvm.waitFor(60, TimeUnit.SECONDS)).isTrue();
            if (jvm.exitValue() == 0) {
                return tmp;
            }
            output = Files.readString(log);
        }
        throw new AssertionError("No server has started: " + output);
    }

    @Test
    void stopsAServerWithoutLeavingItsSharedMemoryBehind(@TempDir Path parent) throws Exception {
        Path tmp = leaveServer(parent);
        Path data;
        try (Stream<Path> dirs = Files.list(tmp)) {
            data = dirs.filter(dir -> dir.getFileName().toString().startsWith("epg")).findFirst().orElseThrow();
        }
        List<String> pid = Files.readAllLines(data.resolve("postmaster.pid"));
        ProcessHandle server = ProcessHandle.of(Long.parseLong(pid.getFirst().strip())).orElseThrow();
        String segment = pid.get(6).strip().split(" +")[1];
        assertThat(segments()).contains(segment);

        LeftServers servers = new LeftServers(tmp);
        servers.close();
        assertThat(server.isAlive()).isFalse();
        assertThat(segments()).doesNotContain(segment);
        assertThat(data).doesNotExist();
        assertThat(servers.failedStarts()).isZero();

        Files.createDirectory(tmp.resolve("epg123")); // what is left when initdb fails
        assertThat(servers.failedStarts()).isEqualTo(1);
    }

    /** If both did, they could get in each other's way, and what is left would look like a server that could not start. */
    @Test
    void aTestJvmLeavesItToThisToDeleteTheDirectoryOfAServer(@TempDir Path parent) throws Exception {
        Path tmp = leaveServer(parent, "close");
        try (Stream<Path> dirs = Files.list(tmp)) {
            assertThat(dirs.filter(dir -> dir.getFileName().toString().startsWith("epg"))).singleElement()
                .satisfies(dir -> assertThat(dir.resolve("epg-lock")).exists());
        }

        LeftServers servers = new LeftServers(tmp);
        servers.close();
        try (Stream<Path> dirs = Files.list(tmp)) {
            assertThat(dirs.filter(dir -> dir.getFileName().toString().startsWith("epg"))).isEmpty();
        }
    }

    @Test
    void goesOnWithTheOthersWhenOneCannotBeCleanedUp(@TempDir Path tmp) throws Exception {
        for (String name : List.of("epg1", "epg2", "epg3")) {
            Files.createFile(Files.createDirectory(tmp.resolve(name)).resolve("epg-lock"));
        }
        Files.createFile(tmp.resolve("epg2/postmaster.pid")); // its JVM died before the server had written its id
        LeftServers servers = new LeftServers(tmp);
        servers.close();
        try (Stream<Path> dirs = Files.list(tmp)) {
            assertThat(dirs).containsExactly(tmp.resolve("epg2"));
        }
    }

    /** Their ids, which are in the second column on both Linux and macOS. */
    private static List<String> segments() throws Exception {
        Process ipcs = new ProcessBuilder("ipcs", "-m").start();
        return new String(ipcs.getInputStream().readAllBytes(), StandardCharsets.UTF_8).lines()
            .map(line -> line.split("\\s+")).filter(columns -> columns.length > 2).map(columns -> columns[1]).toList();
    }
}
