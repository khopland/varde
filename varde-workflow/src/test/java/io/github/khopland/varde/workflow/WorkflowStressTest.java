package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

/** Two nodes work on runs that wait for each other, while steps fail and clients send signals. */
final class WorkflowStressTest {

    private static final int RUNS = 150;

    record Go(int value) {}

    interface Parent extends WorkflowSpec<Integer, Integer> {}

    interface Child extends WorkflowSpec<Integer, Integer> {}

    private static VardeWorkflows workflows() {
        return VardeWorkflows.builder()
            .defaultWorkflowOptions(o -> o.concurrency(4)
                .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(1), Duration.ofMillis(5)).attempts(50)))
            .handlers(
                Workflow.forSpec(Parent.class).method((input, flow) -> {
                    flow.transactVoid("count", conn -> {
                        try (var ps = conn.prepareStatement("INSERT INTO done (id) VALUES (?)")) {
                            ps.setString(1, flow.businessKey());
                            ps.executeUpdate();
                        }
                        fail();
                    });
                    Flow.Fork<Integer> call = flow.fork("call", branch -> branch.child("child", Child.class, input)
                        + branch.step("nothing", () -> {
                            fail();
                            return 0;
                        }));
                    int won = flow.race("race", racer(1), racer(2), racer(3));
                    int parts = flow.mapParallel("part", List.of(1, 2, 3, 4, 5), 2, (branch, item) -> branch.step("half", () -> {
                        fail();
                        return item;
                    }) + branch.step("other", () -> -item)).stream().mapToInt(Integer::intValue).sum();
                    int recorded = flow.step("won", () -> {
                        fail();
                        return won;
                    });
                    int go = flow.await("go", Go.class, Duration.ofMinutes(5)).value();
                    int called = call.join();
                    return flow.step("sum", () -> {
                        fail();
                        return called + go + parts + (won == recorded ? 0 : 1_000_000);
                    });
                }),
                Workflow.forSpec(Child.class)
                    .method((input, flow) -> flow.step("work", () -> {
                        fail();
                        return input * 10;
                    })))
            .build();
    }

    private static Flow.Branch<Integer> racer(int number) {
        return branch -> branch.step("begin", () -> {
            fail();
            return number;
        }) + branch.step("end", () -> {
            fail();
            return 0;
        });
    }

    private static void fail() {
        if (ThreadLocalRandom.current().nextInt(4) == 0) {
            throw new IllegalStateException("now and then");
        }
    }

    private final VardeWorkflows first = workflows();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .configure(b -> b.codecs(new JacksonPayloadCodecs(JsonMapper.builder().build())).configure(first));

    @Test
    void everyRunEndsWithTheRightResultAndItsSqlOnce() throws Exception {
        try (var conn = ext.dataSource().getConnection(); var st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS done");
            st.execute("CREATE TABLE done (id text NOT NULL)");
        }
        VardeWorkflows second = workflows();
        Varde.Builder builder = Varde.builder(ext.dataSource()).nodeName("second").migrateSchema(false)
            .defaultRetention(Retention.allOutcomes(Duration.ofDays(7)))
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()));
        builder.configure(second);
        try (Varde node = builder.build()) {
            node.start();
            List<RunHandle<Integer>> runs = new ArrayList<>();
            for (int i = 0; i < RUNS; i++) {
                runs.add((i % 2 == 0 ? first : second).start(Parent.class, "k" + i, i));
            }
            for (int i = 0; i < RUNS; i++) {
                assertThat((i % 3 == 0 ? first : second).signal(runs.get(i).id(), new Go(1))).isEqualTo(SignalDelivery.DELIVERED);
            }
            for (int i = 0; i < RUNS; i++) {
                assertThat(runs.get(i).await(Duration.ofSeconds(30))).isEqualTo(i * 10 + 1);
            }
        }
        try (var conn = ext.dataSource().getConnection(); var st = conn.createStatement();
             var rs = st.executeQuery("SELECT count(*), count(DISTINCT id) FROM done")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt(1)).isEqualTo(RUNS);
            assertThat(rs.getInt(2)).isEqualTo(RUNS);
        }
    }
}
