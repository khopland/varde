package io.github.khopland.varde.junit;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** {@link io.github.khopland.varde.Task#revivedFrom()} names the dead letter a revived task came from. */
class RevivedFromTest {

    private static final TopicRef<String> TOPIC = TopicRef.of("revived-from", String.class);

    private final List<String> seen = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.topic(TOPIC, TopicOptions.builder().concurrency(1).batchSize(1).build(), task -> {
            seen.add(task.id() + "<-" + task.revivedFrom());
            return "ok".equals(task.payload()) ? Decision.success() : Decision.deadLetter(new IllegalStateException("no"));
        }));

    @Test
    void revivedTasksNameTheDeadLetterTheyCameFrom() {
        long first = ext.varde().push(TaskDraft.of(TOPIC, "a", "bad")).taskId();
        ext.tester().step(TOPIC);
        assertThat(seen).containsExactly(first + "<-null");

        assertThat(ext.varde().admin().reviveDeadLetters(first)).isEqualTo(1);
        ext.tester().step(TOPIC);
        long second = ext.tester().task(TOPIC, "a").taskId();
        assertThat(second).isNotEqualTo(first);
        assertThat(seen).last().isEqualTo(second + "<-" + first);

        // A revive of a revived task names its immediate predecessor; so does a revive with an edited payload
        Optional<Long> third = ext.varde().admin().reviveWithPayload(TOPIC, second, "ok");
        assertThat(third).isPresent();
        ext.tester().step(TOPIC);
        assertThat(seen).last().isEqualTo(third.get() + "<-" + second);
        ext.tester().assertSucceeded(TOPIC, "a");
    }
}
