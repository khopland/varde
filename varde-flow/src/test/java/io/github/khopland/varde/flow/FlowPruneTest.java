package io.github.khopland.varde.flow;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;

import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

class FlowPruneTest {

    @VardeName("pruned")
    @FunctionalInterface
    interface PrunedWorkflow extends WorkflowHandler<String, String> {}

    private final VardeFlows flows = VardeFlows.builder()
        .handler((PrunedWorkflow) (_, in) -> in)
        .runPruneInterval(Duration.ofMillis(50))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .configure(b -> b
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .configure(flows));

    /** More than one batch, with no activation to trigger the pruning. */
    @Test
    void idleNodePrunesAnyNumberOfExpiredRuns() throws Exception {
        RunHandle<String> run = flows.start(PrunedWorkflow.class, "template", "x");
        run.await(Duration.ofSeconds(30));
        ext.awaitIdle(WorkflowDefinition.TOPIC_PREFIX + "pruned", Duration.ofSeconds(30));
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("""
                INSERT INTO varde.flow_run
                SELECT (jsonb_populate_record(r, jsonb_build_object(
                            'id', gen_random_uuid(), 'business_key', 'expired-' || n,
                            'expires_at', r.created_at - interval '1 hour'))).*
                  FROM varde.flow_run r, generate_series(1, 2500) n
                """);
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            long left;
            do {
                try (ResultSet rs = st.executeQuery("SELECT count(*) FROM varde.flow_run")) {
                    rs.next();
                    left = rs.getLong(1);
                }
            } while (left > 1 && System.nanoTime() < deadline);
            assertThat(left).isEqualTo(1);
        }
        assertThat(run.status()).isEqualTo(RunStatus.COMPLETED);
    }
}
