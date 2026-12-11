package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.BatchDraft;
import io.github.khopland.varde.BatchResult;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** {@link VardeTester#drainBatch}: runs children (jumping the clock past delays) and the released callback. */
class DrainBatchTest {

    private static final TopicRef<String> WORK = TopicRef.of("drain-batch-work", String.class);
    private static final TopicRef<String> DONE = TopicRef.of("drain-batch-done", String.class);

    private final List<String> done = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .topic(WORK, TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build(), _ -> Decision.success())
        .topic(DONE, TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build(), t -> {
            done.add(t.identifier() + ":" + BatchDraft.batchId(t).orElse(-1));
            return Decision.success();
        }));

    @Test
    void drainsDelayedChildrenAndRunsTheCallback() {
        BatchResult result = ext.varde().pushBatch(BatchDraft.builder()
            .add(TaskDraft.of(WORK, "now", "1"))
            .add(TaskDraft.builder(WORK, "tomorrow").payload("2").delay(Duration.ofDays(1)).build())
            .onCompleted(TaskDraft.of(DONE, "album", "a"))
            .build());

        VardeAdmin.BatchInfo info = ext.tester().drainBatch(result.batchId());

        assertThat(info.result()).isEqualTo(BatchDraft.Result.COMPLETED);
        assertThat(info.succeeded()).isEqualTo(2);
        assertThat(done).containsExactly("album:" + result.batchId());
    }
}
