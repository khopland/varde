package io.github.khopland.varde.junit;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** {@link io.github.khopland.varde.Task#revivedFrom()} names the dead letter a revived task came from. */
class RevivedFromTest {

    @VardeName("revived-from")
    interface RevivedFromTopic extends TopicHandler<String> {}

    private final List<String> seen = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.handler(new RevivedFromTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).batchSize(1);
            }

            @Override
            public Decision handle(Task<String> task) {
                seen.add(task.id() + "<-" + task.revivedFrom());
                return "ok".equals(task.payload()) ? Decision.success() : Decision.deadLetter(new IllegalStateException("no"));
            }
        }));

    @Test
    void revivedTasksNameTheDeadLetterTheyCameFrom() {
        long first = ext.varde().push(TaskDraft.of(RevivedFromTopic.class, "a", "bad")).taskId();
        ext.tester().step(RevivedFromTopic.class);
        assertThat(seen).containsExactly(first + "<-null");

        assertThat(ext.varde().admin().reviveDeadLetters(first)).isEqualTo(1);
        ext.tester().step(RevivedFromTopic.class);
        long second = ext.tester().task(RevivedFromTopic.class, "a").taskId();
        assertThat(second).isNotEqualTo(first);
        assertThat(seen).last().isEqualTo(second + "<-" + first);

        // A revive of a revived task names its immediate predecessor; so does a revive with an edited payload
        Optional<Long> third = ext.varde().admin().reviveWithPayload(RevivedFromTopic.class, second, "ok");
        assertThat(third).isPresent();
        ext.tester().step(RevivedFromTopic.class);
        assertThat(seen).last().isEqualTo(third.get() + "<-" + second);
        ext.tester().assertSucceeded(RevivedFromTopic.class, "a");
    }
}
