package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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

    private static final TopicRef<String> USUAL = TopicRef.of("usual", String.class);
    private static final TopicRef<String> STRICT = TopicRef.of("strict", String.class);

    private static class Usual implements TopicHandler<String> {
        @Override
        public TopicRef<String> topic() {
            return USUAL;
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    private static final class Strict extends Usual {
        @Override
        public TopicRef<String> topic() {
            return STRICT;
        }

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

    @ParameterizedTest
    @ValueSource(strings = {
        "-agentlib:jdwp=server=y,suspend=n,transport=dt_socket",
        "-Xrunjdwp:server=y,suspend=n,transport=dt_socket",
        "-agentlib:jdwp=onthrow,transport=dt_socket,server=n"
    })
    void theOrderOfTheOptionsDoesNotMatter(String argument) {
        assertThat(Debugger.started(List.of(argument))).isFalse();
    }

    @Test
    void anAgentWithoutOptionsConnectsByItself() {
        assertThat(Debugger.started(List.of("-agentlib:jdwp"))).isTrue();
    }

    @Test
    void thisJvmIsDebuggedOnlyIfItsArgumentsSaySo() {
        List<String> arguments = ManagementFactory.getRuntimeMXBean().getInputArguments();
        assertThat(Debugger.isPossible()).isEqualTo(arguments.stream().anyMatch(argument -> argument.contains("jdwp")));
        assertThat(Debugger.startedThisJvm()).isEqualTo(Debugger.started(arguments));
    }
}
