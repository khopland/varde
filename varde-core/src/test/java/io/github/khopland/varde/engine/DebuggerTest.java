package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** When a JVM counts as one that is debugged, and what that changes. {@link BreakpointTest} has the real thing. */
class DebuggerTest {

    private HikariDataSource ds;

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(6);
    }

    @AfterEach
    void closePool() {
        ds.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "-agentlib:jdwp=transport=dt_socket,address=127.0.0.1:62511,suspend=y,server=n", // IntelliJ IDEA, VS Code, Eclipse
        "-agentlib:jdwp=transport=dt_socket,address=localhost:62511",
        "-agentlib:jdwp=transport=dt_socket,server=y,suspend=y,address=5005", // gradle bootRun --debug-jvm, mvnDebug
        "-Xrunjdwp:transport=dt_socket,server=y,address=5005",
        "-agentpath:/opt/jdk/lib/libjdwp.so=transport=dt_socket,server=n,address=5005"
    })
    void aJvmThatCannotStartWithoutADebuggerIsDebugged(String argument) {
        assertThat(Debugger.started(List.of("-Xmx1g", argument))).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "-Xmx1g",
        "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5005", // what containers in production have
        "-agentlib:jdwp=transport=dt_socket,server=y,onthrow=java.lang.OutOfMemoryError,launch=/bin/dump",
        "-agentlib:hprof=heap=dump"
    })
    void aJvmThatRunsWithoutADebuggerIsNot(String argument) {
        assertThat(Debugger.started(List.of(argument))).isFalse();
    }

    @VardeName("usual")
    private static class Usual implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @VardeName("strict")
    private static final class Strict extends Usual {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.batchDeadline(TopicOptions.DEFAULT_BATCH_DEADLINE).executionTimeout(Duration.ofSeconds(5));
        }
    }

    private VardeEngine node(Varde.Builder builder) {
        VardeEngine varde = (VardeEngine) builder.handler(new Usual()).handler(new Strict()).build();
        varde.start();
        return varde;
    }

    private Varde.Builder builder() {
        return Varde.builder(ds).migrateSchema(false).listenNotifications(false);
    }

    @Test
    void onlyWhatNobodyHasSetIsLonger() {
        try (VardeEngine varde = node(builder().debugging(true))) {
            assertThat(varde.config.nodeLease()).isEqualTo(Debugger.NODE_LEASE);
            assertThat(varde.lifecycle.workerTopics.get("usual").batchDeadline()).isEqualTo(Debugger.DEADLINE);
            assertThat(varde.lifecycle.workerTopics.get("strict").batchDeadline()).isEqualTo(TopicOptions.DEFAULT_BATCH_DEADLINE);
            assertThat(varde.lifecycle.workerTopics.get("strict").executionTimeout()).isEqualTo(Duration.ofSeconds(5));
        }
        try (VardeEngine varde = node(builder().debugging(true).nodeLease(Duration.ofSeconds(12)))) {
            assertThat(varde.config.nodeLease()).isEqualTo(Duration.ofSeconds(12));
        }
        try (VardeEngine varde = node(builder().debugging(false))) {
            assertThat(varde.config.nodeLease()).isEqualTo(Duration.ofSeconds(30));
            assertThat(varde.lifecycle.workerTopics.get("usual").batchDeadline()).isEqualTo(TopicOptions.DEFAULT_BATCH_DEADLINE);
        }
    }

    @Test
    void onlyNodesWhoseProcessIsGoneAreTakenOver(@TempDir Path notes) throws Exception {
        try (VardeEngine varde = node(builder().debugging(false))) {
            TestDb.update(ds, "INSERT INTO varde.node (id, name, started_at, heartbeat_at, expires_at) OVERRIDING SYSTEM VALUE SELECT id, 'debugged', "
                + "'2026-01-01 12:00:00.123456Z', now(), now() + interval '1 hour' FROM generate_series(1001, 1003) id");
            String mine = ProcessHandle.current().info().startInstant().map(Instant::toString).orElse("");
            Path gone = note(notes, 1001, ProcessHandle.current().pid(), "2020-01-01T00:00:00Z", "2026-01-01T12:00:00.123456Z");
            Path running = note(notes, 1002, ProcessHandle.current().pid(), mine, "2026-01-01T12:00:00.123456Z");
            Path elsewhere = note(notes, 1003, ProcessHandle.current().pid(), "2020-01-01T00:00:00Z", "2026-01-01T13:00:00Z");
            Files.writeString(notes.resolve("half.tmp"), "id=1");

            new KilledNodes(varde, notes).takeOver();

            assertThat(TestDb.query(ds, "SELECT array_position(array_agg(id ORDER BY id), 1001) FROM varde.node "
                + "WHERE name = 'debugged' AND stopped_at IS NOT NULL")).isEqualTo(1);
            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.node WHERE name = 'debugged' AND stopped_at IS NOT NULL"))
                .isEqualTo(1);
            assertThat(gone).doesNotExist();
            assertThat(running).exists();
            assertThat(elsewhere).as("a node of another database, which has to find it").exists();
        }
    }

    @Test
    void aNodeThatStopsLeavesNoNote(@TempDir Path notes) throws Exception {
        try (VardeEngine varde = node(builder().debugging(false))) {
            KilledNodes nodes = new KilledNodes(varde, notes.resolve("new"));
            nodes.remember(7, Instant.now());
            nodes.remember(8, Instant.now());
            try (var files = Files.list(notes.resolve("new"))) {
                assertThat(files).as("only of the latest lease").hasSize(1);
            }
            nodes.forget();
            assertThat(notes.resolve("new")).isEmptyDirectory();
        }
    }

    private static Path note(Path directory, long id, long pid, String processStartedAt, String startedAt) throws Exception {
        Properties node = new Properties();
        node.setProperty("id", Long.toString(id));
        node.setProperty("name", "debugged");
        node.setProperty("startedAt", startedAt);
        node.setProperty("pid", Long.toString(pid));
        node.setProperty("processStartedAt", processStartedAt);
        Path path = directory.resolve(id + ".node");
        try (var out = Files.newOutputStream(path)) {
            node.store(out, null);
        }
        return path;
    }
}
