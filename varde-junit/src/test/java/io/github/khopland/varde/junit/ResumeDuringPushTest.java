package io.github.khopland.varde.junit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** A suspended task that is resumed while another transaction pushes a task for the same identifier with COALESCE. */
final class ResumeDuringPushTest {

    @VardeName("rdp-sync")
    interface Sync extends TopicHandler<String> {}

    private final List<String> handled = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b.handler((Sync) task -> {
        handled.add(String.valueOf(task.payload()));
        return Decision.success();
    }));

    private static TaskDraft<String> sync(String payload) {
        return TaskDraft.builder(Sync.class, "customer-1").payload(payload).coalesce().build();
    }

    @Test
    void bothTasksRunAndLaterPushesJoinTheNewerOne() throws Exception {
        VardeAdmin admin = ext.varde().admin();
        long old = ext.varde().push(sync("old")).taskId();
        assertThat(admin.tasks(old).suspend("hold")).isEqualTo(1);

        CompletableFuture<Integer> resumed;
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            assertThat(ext.varde().on(conn).push(sync("new")).taskId()).isNotEqualTo(old);
            // The resumed task would take the place in the unique index that the push has, so it waits for its transaction
            resumed = CompletableFuture.supplyAsync(() -> admin.tasks(old).resume(), Thread::startVirtualThread);
            awaitLockWait();
            conn.commit();
        }
        assertThat(resumed.get(20, TimeUnit.SECONDS)).isEqualTo(1);

        assertThat(ext.varde().push(sync("newest")).taskId()).as("joins the newer task").isNotEqualTo(old);
        ext.tester().drain(Sync.class);
        assertThat(handled).containsExactlyInAnyOrder("old", "newest"); // they run at the same time
    }

    private void awaitLockWait() throws SQLException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            while (true) {
                try (ResultSet rs = st.executeQuery("SELECT count(*) FROM pg_stat_activity"
                    + " WHERE wait_event_type = 'Lock' AND datname = current_database()")) {
                    rs.next();
                    if (rs.getInt(1) > 0) {
                        return;
                    }
                }
                assertThat(System.nanoTime()).as("the resume waits for the push").isLessThan(deadline);
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
            }
        }
    }
}
