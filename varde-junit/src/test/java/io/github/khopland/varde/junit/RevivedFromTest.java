package io.github.khopland.varde.junit;

import java.time.Instant;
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

/** What a revived or replayed task knows about the one it came from. */
class RevivedFromTest {

    @VardeName("revived-from")
    interface RevivedFromTopic extends TopicHandler<String> {}

    private final List<String> seen = new CopyOnWriteArrayList<>();
    private final List<String> keys = new CopyOnWriteArrayList<>();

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
                keys.add(task.idempotencyKey());
                return "ok".equals(task.payload()) ? Decision.success() : Decision.deadLetter(new IllegalStateException("no"));
            }
        }));

    @Test
    void revivedTasksNameTheDeadLetterTheyCameFrom() {
        long first = ext.varde().push(TaskDraft.of(RevivedFromTopic.class, "a", "bad")).taskId();
        ext.tester().step(RevivedFromTopic.class);
        assertThat(seen).containsExactly(first + "<-null");

        assertThat(ext.varde().admin().tasks(first).revive()).isEqualTo(1);
        ext.tester().step(RevivedFromTopic.class);
        long second = ext.tester().task(RevivedFromTopic.class, "a").taskId();
        assertThat(second).isNotEqualTo(first);
        assertThat(seen).last().isEqualTo(second + "<-" + first);

        // A revive of a revived task names its immediate predecessor; so does a revive with an edited payload
        Optional<Long> third = ext.varde().admin().reviveWithPayload(RevivedFromTopic.class, second, "ok");
        assertThat(third).isPresent();
        ext.tester().step(RevivedFromTopic.class);
        assertThat(seen).last().isEqualTo(third.get() + "<-" + second);
        VardeAssertions.assertThat(ext).task(RevivedFromTopic.class, "a").succeeded();
    }

    @Test
    void aRevivedTaskKeepsItsIdempotencyKeyAndAReplayedOneGetsANewOne() {
        long first = ext.varde().push(TaskDraft.of(RevivedFromTopic.class, "a", "bad")).taskId();
        ext.tester().step(RevivedFromTopic.class);
        ext.varde().admin().tasks(first).revive();
        ext.tester().step(RevivedFromTopic.class);
        long second = ext.tester().task(RevivedFromTopic.class, "a").taskId();
        ext.varde().admin().tasks(second).revive();
        ext.tester().step(RevivedFromTopic.class);
        assertThat(keys).hasSize(3).containsOnly(keys.getFirst());
        assertThat(keys.getFirst()).startsWith("revived-from:" + first + ":");

        // Other systems may refuse a key that comes with another payload
        long third = ext.tester().task(RevivedFromTopic.class, "a").taskId();
        long edited = ext.varde().admin().reviveWithPayload(RevivedFromTopic.class, third, "ok").orElseThrow();
        ext.tester().step(RevivedFromTopic.class);
        assertThat(keys).last().asString().startsWith("revived-from:" + edited + ":");

        // A replay does the work once more, and was not revived itself
        long replayed = ext.varde().admin().replay(edited).orElseThrow();
        ext.tester().step(RevivedFromTopic.class);
        assertThat(keys).last().asString().startsWith("revived-from:" + replayed + ":");
        assertThat(seen).last().isEqualTo(replayed + "<-null");
    }

    @Test
    void theIdempotencyKeyTellsTasksOfTheSameIdApart() {
        TestTask<String> task = TestTask.of(RevivedFromTopic.class, "a", "x");
        Instant pushedAt = Instant.parse("2026-01-02T03:04:05.123456Z");
        assertThat(task.withCreatedAt(pushedAt).idempotencyKey())
            .isEqualTo("revived-from:" + task.id() + ":1767323045123456")
            .isNotEqualTo(task.withCreatedAt(pushedAt.plusNanos(1_000)).idempotencyKey());
    }
}
