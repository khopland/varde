package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;
import java.sql.Connection;
import java.sql.Statement;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** A commit locks its task and then the batch. A cancellation has to do the same, or the two would wait for each other. */
class BatchCancelTest {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aCancellationWaitsForTheTasksBeforeItLocksTheBatch(boolean byKey) throws Exception {
        try (HikariDataSource ds = TestDb.create(4);
             Varde varde = Varde.builder(ds).nodeName("n").migrateSchema(false).producerOnly().build()) {
            varde.start();
            long batch = varde.batches().create("b").key("k").open();
            varde.push(TaskDraft.ofInternal("mail", TestDb.STRING, "t", "v").toBuilder().batch(batch).build());
            try (Connection commit = ds.getConnection(); Statement st = commit.createStatement()) {
                commit.setAutoCommit(false);
                st.execute("SELECT FROM varde.run_queue FOR UPDATE");
                CompletableFuture<Boolean> cancelled = CompletableFuture.supplyAsync(() -> {
                    try (Connection conn = ds.getConnection()) {
                        conn.setAutoCommit(false);
                        boolean done = byKey ? varde.on(conn).batches().cancelByKey("k") : varde.on(conn).batches().cancel(batch);
                        conn.commit();
                        return done;
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                });
                TestDb.awaitLockWait(ds);
                st.execute("SELECT FROM varde.task_batch FOR UPDATE NOWAIT");
                commit.commit();
                assertThat(cancelled.get(20, TimeUnit.SECONDS)).isTrue();
            }
            assertThat(varde.batches().get(batch).orElseThrow().state()).isEqualTo(BatchInfo.State.CANCELLED);
        }
    }
}
