package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.engine.Db;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.workflow.Backend.Message;
import io.github.khopland.varde.workflow.Backend.NewRun;
import io.github.khopland.varde.workflow.Backend.Save;
import io.github.khopland.varde.workflow.Values.Stored;
import io.github.khopland.varde.workflow.WorkflowAdmin.RunQuery;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * What the statements read when there are many runs and messages: never the whole of a table, also when the planner
 * believes that it is empty. Each statement runs as the engine sends it, and Postgres counts the scans and the pages.
 */
final class WorkflowPlanTest {

    /** Runs per statement. */
    private static final int BATCH = 10;

    /** What the planner believes about the tables. */
    enum Statistics {
        FRESH,
        /** From before there were runs. */
        OLD,
        /** From a vacuum that found only removed rows, but had to leave them because of a transaction that is still open. */
        ALL_DEAD
    }

    interface Flow extends WorkflowSpec<String, String> {}

    @FunctionalInterface
    private interface Work {
        void run(RunStore store) throws Exception;
    }

    private record Hot(int pages, Work work) {}

    private record Cost(long scans, long pages, long updated, long updatedInPlace) {}

    private final VardeWorkflows workflows = VardeWorkflows.of(
        Workflow.forSpec(Flow.class).step("s", String.class, (run, _) -> run.input()).returns(String.class));

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b.configure(workflows));

    @ParameterizedTest
    @EnumSource
    void statementsReadFewPages(Statistics statistics) throws Exception {
        Engine engine = workflows.engine();
        Instant now = engine.now();
        workflows.start(Flow.class, "first", "x"); // creates the topic
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("ALTER TABLE varde.workflow_run SET (autovacuum_enabled = false)");
            st.execute("ALTER TABLE varde.run_queue SET (autovacuum_enabled = false)");
            st.execute("ANALYZE varde.workflow_run, varde.run_queue");
            seed(st);
            if (statistics == Statistics.FRESH) {
                st.execute("ANALYZE varde.workflow_run, varde.run_queue");
            } else if (statistics == Statistics.ALL_DEAD) {
                st.execute("UPDATE pg_class SET reltuples = 0, relpages = pg_relation_size(oid) / 8192"
                    + " WHERE relname LIKE 'workflow\\_run%' OR relname LIKE 'run\\_queue%'");
            }
            List<UUID> open = IntStream.range(0, BATCH).mapToObj(i -> UUID.fromString("%08d-0000-7000-8000-000000000000"
                .formatted(70_000 + i * 100))).toList();
            List<RunRow> loaded = engine.store.load("flow", open);
            Map<String, Hot> statements = new LinkedHashMap<>();
            statements.put("load with waiting messages", new Hot(110, store -> assertThat(store.load("flow", open)).hasSize(BATCH)
                .allSatisfy(run -> assertThat(run.waiting).hasSize(2))));
            statements.put("remove waiting messages", new Hot(90, _ -> remove(conn, loaded)));
            statements.put("save a step", new Hot(110, store -> save(store, open, now, false)));
            statements.put("save and finish", new Hot(250, store -> save(store, open, now, true)));
            statements.put("start a run", new Hot(30, store -> assertThat(store.insert(newRun(now, "new"), List.of())).isTrue()));
            statements.put("start a run whose key is taken", new Hot(15, store ->
                assertThat(store.insert(newRun(now, "k70000"), List.of())).isFalse()));
            statements.put("find the holder of a key", new Hot(20, store ->
                assertThat(store.holder("flow", "k70000", now)).isNotNull()));
            statements.put("find a run by its key", new Hot(15, store -> assertThat(store.find("flow", "k70000")).isNotNull()));
            statements.put("send a signal", new Hot(30, store -> assertThat(store.send(Message.cancel("flow", open.getFirst(), null)))
                .isNotNull()));
            statements.put("look for finished runs", new Hot(60, store -> assertThat(store.finished(open)).isEmpty()));
            statements.put("find children to cancel", new Hot(15, store -> assertThat(store.cancelChildren(
                store.load(List.of(open.getFirst())).getFirst())).hasSize(3)));
            statements.put("list the newest runs", new Hot(15, store -> assertThat(store.list(RunQuery.all())).hasSize(50)));
            statements.put("list the open runs of a workflow", new Hot(15, store -> assertThat(store.list(RunQuery.all()
                .workflowName("flow").statuses(Set.of(RunStatus.WAITING)))).hasSize(50)));
            statements.put("prune", new Hot(400, store -> assertThat(store.prune(now, 50)).isEqualTo(50)));
            conn.setAutoCommit(false);
            SoftAssertions soft = new SoftAssertions();
            Map<String, Cost> costs = new LinkedHashMap<>();
            for (Map.Entry<String, Hot> hot : statements.entrySet()) {
                Cost before = counts(st);
                hot.getValue().work.run(engine.store.join(conn));
                Cost after = counts(st);
                conn.rollback();
                Cost cost = new Cost(after.scans - before.scans, after.pages - before.pages, after.updated - before.updated,
                    after.updatedInPlace - before.updatedInPlace);
                costs.put(hot.getKey(), cost);
                soft.assertThat(cost.scans).as("%s scans a table", hot.getKey()).isZero();
                soft.assertThat(cost.pages).as("pages that %s reads", hot.getKey()).isLessThanOrEqualTo(hot.getValue().pages);
            }
            soft.assertThat(costs.get("save a step").updatedInPlace).as("recording a step writes no index")
                .isEqualTo(costs.get("save a step").updated).isEqualTo(BATCH);
            soft.assertAll();
        }
    }

    /** 70,000 finished runs, then 10,000 that wait. Every 100th of those has three children, and all have two messages. */
    private static void seed(Statement st) throws SQLException {
        String columns = "id, workflow_name, business_key, parent_run_id, cancel_with_parent, version, outcome, status, expires_at,"
            + " input_type, input, updated_at";
        st.execute("INSERT INTO varde.workflow_run (" + columns + ") SELECT " + id("i") + "::uuid,"
            + " CASE WHEN i % 20 = 0 THEN 'other' ELSE 'flow' END, 'k' || i, NULL, false, 1, 3, 3,"
            + " now() + interval '1 minute' * (i - 2000), 'text', '\\x00', now() FROM generate_series(0, 69999) i");
        st.execute("INSERT INTO varde.workflow_run (" + columns + ") SELECT " + id("i") + "::uuid, 'flow', 'k' || i,"
            + " CASE WHEN i % 100 BETWEEN 1 AND 3 THEN " + id("i - i % 100") + "::uuid END, true, 1, NULL, 1, NULL,"
            + " 'text', '\\x00', now() FROM generate_series(70000, 79999) i");
        st.execute("INSERT INTO varde.run_queue (task_id, topic_id, created_at, run_at, identifier, lane_key, stage, content_type, payload)"
            + " SELECT nextval('varde.task_id_seq'), t.id, now(), now(), " + id("i") + ", " + id("i") + ", 0, 'bin', ''"
            + " FROM varde.topic t, generate_series(70000, 79999) i, generate_series(1, 2) WHERE t.name = 'workflow.flow'");
    }

    private static String id(String number) {
        return "(lpad((" + number + ")::text, 8, '0') || '-0000-7000-8000-000000000000')";
    }

    private static NewRun newRun(Instant now, String key) {
        return new NewRun(RunStore.newId(now), "flow", key, KeyUniqueness.FOREVER, null, null, false, 1, null, Stored.text("x"), now, Map.of());
    }

    private static void save(RunStore store, List<UUID> ids, Instant now, boolean finish) throws Exception {
        List<Save> saves = new ArrayList<>();
        for (RunRow run : store.load(ids)) {
            run.status = finish ? RunStatus.COMPLETED : RunStatus.WAITING;
            run.journal().add(new Journal.Entry("s", EventKind.STEP, StepStatus.OK, now, Stored.text("x")));
            saves.add(new Save(run, run.journal().unsaved(), now, finish ? now.plus(Duration.ofDays(1)) : null, null, List.of(),
                List.of(), List.of(), List.of()));
        }
        store.saveAll(saves.stream().map(store::prepare).toList());
    }

    /** Looks up the waiting messages, and for each one that this node handles. It has none of those, so all of them stay. */
    private static void remove(Connection conn, List<RunRow> runs) throws SQLException {
        List<RunRow.Waiting> waiting = runs.stream().map(run -> run.waiting.getLast()).toList();
        List<RunRow.Waiting> handled = runs.stream().map(run -> run.waiting.getFirst()).toList();
        assertThat(new Db(() -> Duration.ZERO).sql(RunStore.REMOVE)
            .column("tasks", waiting, RunRow.Waiting::task).column("created", waiting, RunRow.Waiting::createdAt)
            .column("held_ids", handled, RunRow.Waiting::task).column("held_nodes", handled, _ -> 1L)
            .column("held_claims", handled, _ -> 1).column("held_created", handled, RunRow.Waiting::createdAt).update(conn)).isZero();
    }

    /** What this connection did that the statistics collector does not have yet. */
    private static Cost counts(Statement st) throws SQLException {
        try (ResultSet rs = st.executeQuery("""
                SELECT sum(t.seq_scan) FILTER (WHERE t.relname IN ('run_queue', 'workflow_run')),
                       sum(pg_stat_get_xact_blocks_fetched(t.relid))
                           + (SELECT sum(pg_stat_get_xact_blocks_fetched(i.indexrelid)) FROM pg_index i WHERE i.indrelid = ANY (array_agg(t.relid))),
                       sum(t.n_tup_upd) FILTER (WHERE t.relname = 'workflow_run'),
                       sum(t.n_tup_hot_upd) FILTER (WHERE t.relname = 'workflow_run')
                FROM pg_stat_xact_user_tables t WHERE t.schemaname = 'varde'""")) {
            assertThat(rs.next()).isTrue();
            return new Cost(rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4));
        }
    }
}
