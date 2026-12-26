package io.github.khopland.varde.engine;

import static io.github.khopland.varde.engine.TestDb.await;
import static io.github.khopland.varde.engine.TestDb.query;
import static io.github.khopland.varde.engine.TestDb.update;
import static org.assertj.core.api.Assertions.assertThat;

import com.sun.jdi.Bootstrap;
import com.sun.jdi.VMDisconnectedException;
import com.sun.jdi.VirtualMachine;
import com.sun.jdi.connect.Connector;
import com.sun.jdi.connect.LaunchingConnector;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.ClassPrepareEvent;
import com.sun.jdi.event.Event;
import com.sun.jdi.event.EventSet;
import com.sun.jdi.request.BreakpointRequest;
import com.sun.jdi.request.ClassPrepareRequest;
import com.sun.jdi.request.EventRequest;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

/** A real debugger stops a node in another JVM at a breakpoint in a handler, with all its threads. */
class BreakpointTest {

    private static final String TOPIC = "orders";
    private static HikariDataSource ds;

    private VirtualMachine debugged;
    private EventSet stopped;

    /** The program that is debugged. */
    static final class Program {
        private Program() {}

        public static void main(String[] args) throws Exception {
            PGSimpleDataSource ds = new PGSimpleDataSource();
            ds.setUrl(args[0]);
            ds.setUser("postgres");
            Varde varde = Varde.builder(ds).nodeName("debugged").migrateSchema(false).heartbeatInterval(Duration.ofMillis(100))
                .internalTopic(InternalTopic.of(TOPIC, TestDb.STRING, TopicOptions.defaults(), task -> {
                    task.onCommit(conn -> {
                        try (var insert = conn.prepareStatement("INSERT INTO done (task, claim) VALUES (?, ?)")) {
                            insert.setLong(1, task.id());
                            insert.setInt(2, task.claimToken());
                            insert.executeUpdate();
                        }
                    });
                    breakpoint();
                    Thread.sleep(1); // where an interrupt would end the attempt
                    return Decision.success();
                })).build();
            varde.start();
            Thread.currentThread().join();
        }

        static void breakpoint() {}
    }

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(12);
        update(ds, "CREATE TABLE done (task bigint, claim int)");
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    @AfterEach
    void killProgram() {
        if (debugged != null) {
            debugged.process().destroyForcibly();
        }
    }

    @Test
    void aTaskAtABreakpointStaysWithItsNode() throws Exception {
        long task = pushAndStopAtTheBreakpoint();

        try (Varde colleague = colleague()) {
            // As if 40 minutes had passed since the last heartbeat
            update(ds, "UPDATE varde.node SET heartbeat_at = heartbeat_at - interval '40 minutes', expires_at = expires_at - "
                + "interval '40 minutes' WHERE name = 'debugged' AND stopped_at IS NULL");
            ((VardeEngine) colleague).housekeeper.sweep();
            ((VardeEngine) colleague).runHousekeepingOnce();
            assertThat(query(ds, "SELECT count(*) FROM varde.run_queue q JOIN varde.node n ON n.id = q.node_id "
                + "WHERE n.name = 'debugged' AND q.task_id = " + task)).isEqualTo(1);

            stopped.resume();
            await(() -> count("SELECT count(*) FROM done WHERE task = " + task) == 1);
            assertThat(query(ds, "SELECT claim FROM done WHERE task = " + task)).as("the first attempt went on").isEqualTo(1);
            assertThat(query(ds, "SELECT count(*) FROM varde.node WHERE name = 'debugged'")).as("no new lease").isEqualTo(1);
        }
    }

    @Test
    void aTaskWhoseProgramWasStoppedAtABreakpointRunsAgainAtTheNextStart() throws Exception {
        long task = pushAndStopAtTheBreakpoint();
        debugged.process().destroyForcibly().waitFor(); // what the stop button of an IDE comes to
        assertThat(query(ds, "SELECT count(*) FROM varde.run_queue WHERE node_id IS NOT NULL AND task_id = " + task)).isEqualTo(1);

        try (Varde _ = colleague()) {
            await(() -> count("SELECT count(*) FROM done WHERE task = " + task) == 1);
            assertThat(query(ds, "SELECT claim FROM done WHERE task = " + task)).isEqualTo(2);
        }
    }

    private static long count(String sql) {
        try {
            return query(ds, sql);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private Varde colleague() {
        Varde varde = Varde.builder(ds).nodeName("colleague").migrateSchema(false).debugging(false)
            .internalTopic(InternalTopic.of(TOPIC, TestDb.STRING, TopicOptions.defaults(), task -> {
                task.onCommit(conn -> {
                    try (var st = conn.createStatement()) {
                        st.executeUpdate("INSERT INTO done VALUES (" + task.id() + ", " + task.claimToken() + ")");
                    }
                });
                return Decision.success();
            })).build();
        varde.start();
        return varde;
    }

    private long pushAndStopAtTheBreakpoint() throws Exception {
        update(ds, "DELETE FROM varde.node");
        long task = TestDb.seed(ds, TOPIC, TopicOptions.defaults(), "a").getFirst();
        LaunchingConnector connector = Bootstrap.virtualMachineManager().defaultConnector();
        Map<String, Connector.Argument> arguments = connector.defaultArguments();
        arguments.get("main").setValue(Program.class.getName() + " " + ds.getJdbcUrl());
        arguments.get("options").setValue("-Dorg.slf4j.simpleLogger.defaultLogLevel=info -cp \""
            + System.getProperty("java.class.path") + "\"");
        debugged = connector.launch(arguments);
        List<String> output = new CopyOnWriteArrayList<>();
        copy(debugged.process().getInputStream(), output);
        copy(debugged.process().getErrorStream(), output);
        ClassPrepareRequest prepared = debugged.eventRequestManager().createClassPrepareRequest();
        prepared.addClassFilter(Program.class.getName());
        prepared.enable();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        try {
            while (System.nanoTime() < deadline) {
                EventSet events = debugged.eventQueue().remove(100);
                if (events == null) {
                    continue;
                }
                for (Event event : events) {
                    if (event instanceof ClassPrepareEvent program) {
                        BreakpointRequest breakpoint = debugged.eventRequestManager().createBreakpointRequest(
                            program.referenceType().methodsByName("breakpoint").getFirst().location());
                        breakpoint.setSuspendPolicy(EventRequest.SUSPEND_ALL);
                        breakpoint.enable();
                    } else if (event instanceof BreakpointEvent) {
                        // The thread that copies the output can be behind
                        await(() -> output.stream().anyMatch(l -> l.contains("is being debugged")));
                        assertThat(output).as("one line says so").filteredOn(l -> l.contains("is being debugged")).hasSize(1);
                        stopped = events;
                        return task;
                    }
                }
                events.resume();
            }
        } catch (VMDisconnectedException e) {
            throw new AssertionError("The program ended: " + output, e);
        }
        throw new AssertionError("The program did not get to the breakpoint: " + output);
    }

    private static void copy(InputStream in, List<String> lines) {
        Thread.ofPlatform().daemon().start(() -> {
            try (var reader = new java.io.BufferedReader(new java.io.InputStreamReader(in, java.nio.charset.StandardCharsets.UTF_8))) {
                reader.lines().forEach(lines::add);
            } catch (IOException | java.io.UncheckedIOException e) {
                // the program was killed
            }
        });
    }
}
