package io.github.khopland.varde.mutation;

import static org.assertj.core.api.Assertions.assertThat;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LeftServersTest {

    /** Starts a server and dies without stopping it, like a test JVM that PIT gives up on. */
    static final class Dies {
        public static void main(String[] args) throws Exception {
            EmbeddedPostgres server = EmbeddedPostgres.start();
            System.out.println(server.getPort());
            Runtime.getRuntime().halt(1);
        }
    }

    @Test
    void stopsAServerWithoutLeavingItsSharedMemoryBehind(@TempDir Path tmp) throws Exception {
        Process jvm = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Djava.io.tmpdir=" + tmp,
            "-Dot.epg.working-dir=" + Path.of(System.getProperty("java.io.tmpdir"), "embedded-pg"),
            "-cp", System.getProperty("java.class.path"), Dies.class.getName())
            .redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
        assertThat(jvm.waitFor(60, TimeUnit.SECONDS)).isTrue();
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

    /** Their ids, which are in the second column on both Linux and macOS. */
    private static List<String> segments() throws Exception {
        Process ipcs = new ProcessBuilder("ipcs", "-m").start();
        return new String(ipcs.getInputStream().readAllBytes(), StandardCharsets.UTF_8).lines()
            .map(line -> line.split("\\s+")).filter(columns -> columns.length > 2).map(columns -> columns[1]).toList();
    }
}
