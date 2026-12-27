package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link VardeAdmin#withQueryTimeout}: reads and writes give up, and work as usual when nothing is slow. */
class AdminQueryTimeoutTest {

    static final TopicRef<String> SLOW_TOPIC = TopicRef.of("timeouts", String.class);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.topic(SLOW_TOPIC, task -> Decision.success()));

    @Test
    void statementsThatWaitOnALockFailAfterTheTimeout() throws Exception {
        PushResult pushed = ext.varde().push(SLOW_TOPIC, "a", "a");
        VardeAdmin impatient = ext.varde().admin().withQueryTimeout(Duration.ofMillis(300));

        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            conn.setAutoCommit(false);
            st.execute("LOCK TABLE " + ext.varde().schema() + ".run_queue IN ACCESS EXCLUSIVE MODE");
            assertThatThrownBy(() -> impatient.topic(SLOW_TOPIC).stats()).isInstanceOf(VardeException.class);
            assertThatThrownBy(() -> impatient.tasks(pushed.taskId()).cancel()).isInstanceOf(VardeException.class);
            conn.rollback();
        }

        assertThat(impatient.topic(SLOW_TOPIC).stats().ready()).isEqualTo(1);
        assertThat(impatient.cluster().indexStats()).isNotEmpty();
        assertThat(impatient.tasks(pushed.taskId()).cancel()).isEqualTo(1);
    }

    @Test
    void timeoutsMustBePositive() {
        assertThatThrownBy(() -> ext.varde().admin().withQueryTimeout(Duration.ZERO))
            .isInstanceOf(IllegalArgumentException.class);
    }
}
