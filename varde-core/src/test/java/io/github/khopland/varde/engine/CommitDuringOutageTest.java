package io.github.khopland.varde.engine;

import static io.github.khopland.varde.engine.TestDb.await;
import static io.github.khopland.varde.engine.TestDb.query;
import static io.github.khopland.varde.engine.TestDb.update;
import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.InternalTopic;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** A handler that is done when the database goes away has its result committed when it comes back. */
class CommitDuringOutageTest {

    /** More than the quick attempts that any transient error gets, with a claim and then without. */
    private static final int REFUSED = 10;

    private static HikariDataSource ds;

    private final AtomicBoolean down = new AtomicBoolean();
    private final AtomicInteger refused = new AtomicInteger();
    private final AtomicInteger runs = new AtomicInteger();
    private final List<TaskEvent> events = new CopyOnWriteArrayList<>();
    private String refusal = "08001";
    private @Nullable DataSource heartbeats;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(12);
        update(ds, "CREATE TABLE written (task_id bigint NOT NULL)");
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    @BeforeEach
    void emptyTable() throws Exception {
        update(ds, "TRUNCATE written");
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void aFinishedTaskIsCommittedWhenTheDatabaseIsBack(boolean writes) throws Exception {
        String topic = "outage-commit-" + writes;
        try (Varde varde = node(topic, writes ? conn -> insert(conn, 1) : null, true, Duration.ofSeconds(30))) {
            long task = push(varde, topic);
            await(() -> refused.get() >= REFUSED);
            assertThat(isQueued(task)).isTrue();
            down.set(false);
            await(() -> !isQueued(task));
            assertThat(events).anyMatch(TaskEvent.Completed.class::isInstance).noneMatch(TaskEvent.LostClaim.class::isInstance);
        }
        assertThat(runs).hasValue(1);
        assertThat(query(ds, "SELECT count(*) FROM written")).isEqualTo(writes ? 1 : 0);
    }

    @Test
    void aConnectionThatBreaksDuringTheCommitIsAnOutageToo() throws Exception {
        AtomicInteger hooks = new AtomicInteger();
        CommitHook hook = conn -> {
            insert(conn, 1);
            if (hooks.incrementAndGet() == 1) {
                down.set(true);
                conn.abort(Runnable::run);
                throw new IllegalStateException("wrapped, as a library may do", new SQLException("broken", "08006"));
            }
        };
        try (Varde varde = node("outage-hook", hook, false, Duration.ofSeconds(30))) {
            long task = push(varde, "outage-hook");
            await(() -> refused.get() >= REFUSED);
            down.set(false);
            await(() -> !isQueued(task));
        }
        assertThat(runs).hasValue(1);
        assertThat(hooks).hasValue(2);
        assertThat(query(ds, "SELECT count(*) FROM written")).isEqualTo(1);
    }

    @Test
    void anOutageOfAnotherDatabaseInAHookRunsTheTaskAgain() throws Exception {
        AtomicInteger hooks = new AtomicInteger();
        CommitHook hook = _ -> {
            if (runs.get() == 1) {
                hooks.incrementAndGet();
                throw new SQLTransientConnectionException("the other database is down", "08001");
            }
        };
        try (Varde varde = node("outage-other", hook, false, Duration.ofSeconds(30))) {
            long task = push(varde, "outage-other");
            await(() -> !isQueued(task));
        }
        assertThat(runs).hasValue(2);
        assertThat(hooks).as("the usual attempts, for the batch and no more").hasValueLessThanOrEqualTo(4);
    }

    @Test
    void anOutageThatOutlastsTheCommitIsNotTheTasksFailure() throws Exception {
        update(ds, "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS "
            + "$$BEGIN RAISE EXCEPTION 'not now' USING ERRCODE = 'serialization_failure'; END$$");
        update(ds, "CREATE CONSTRAINT TRIGGER refuse AFTER INSERT ON written DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
            + "WHEN (NEW.task_id = -1) EXECUTE FUNCTION refuse()");
        CommitHook hook = conn -> {
            insert(conn, -1); // the commit itself fails, and then there is no connection for another try
            down.set(true);
        };
        refusal = "57P03"; // as while Postgres starts
        heartbeats = ds;
        try (Varde varde = node("outage-long", hook, false, Duration.ofSeconds(2))) {
            push(varde, "outage-long");
            await(() -> events.stream().anyMatch(TaskEvent.LostClaim.class::isInstance));
        }
        assertThat(events).filteredOn(TaskEvent.LostClaim.class::isInstance).first()
            .satisfies(e -> assertThat(((TaskEvent.LostClaim) e).intended()).isInstanceOf(Decision.Success.class));
    }

    @Test
    void aNodeThatLosesItsLeaseMeanwhileGivesUp() throws Exception {
        try (Varde varde = node("outage-fenced", conn -> insert(conn, 1), true, Duration.ofSeconds(2))) {
            long task = push(varde, "outage-fenced");
            await(() -> events.stream().anyMatch(TaskEvent.LostClaim.class::isInstance));
            assertThat(varde.health().fenced()).isTrue();
            assertThat(isQueued(task)).isTrue();
        }
        assertThat(query(ds, "SELECT count(*) FROM written")).isZero();
    }

    private Varde node(String topic, CommitHook hook, boolean goesDown, Duration lease) {
        TopicOptions options = TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build();
        DataSource network = network();
        Varde varde = Varde.builder(network).nodeName(topic).migrateSchema(false).listenNotifications(false)
            .heartbeatInterval(Duration.ofMillis(200)).nodeLease(lease).heartbeatDataSource(heartbeats != null ? heartbeats : network)
            .observer(new VardeObserver() {
                @Override
                public void onEvent(TaskEvent event) {
                    events.add(event);
                }
            })
            .internalTopic(InternalTopic.of(topic, String.class, options, task -> {
                if (hook != null) {
                    task.onCommit(hook);
                }
                if (runs.incrementAndGet() == 1 && goesDown) {
                    down.set(true);
                }
                return Decision.success();
            })).build();
        varde.start();
        return varde;
    }

    /** The database, which refuses connections while it is {@link #down}. */
    private DataSource network() {
        return (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { DataSource.class },
            (_, method, args) -> {
                if (method.getName().equals("getConnection") && down.get()) {
                    if (Thread.currentThread().getName().startsWith("varde-outage")) {
                        refused.incrementAndGet();
                    }
                    throw new SQLException("Connection refused", refusal);
                }
                try {
                    return method.invoke(ds, args);
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            });
    }

    private static long push(Varde varde, String topic) {
        return varde.push(TaskDraft.ofInternal(topic, TestDb.STRING, "k", "v")).taskId();
    }

    private static void insert(Connection conn, long id) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.executeUpdate("INSERT INTO written VALUES (" + id + ")");
        }
    }

    private static boolean isQueued(long task) {
        try {
            return query(ds, "SELECT count(*) FROM varde.run_queue WHERE task_id = " + task) == 1;
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }
}
