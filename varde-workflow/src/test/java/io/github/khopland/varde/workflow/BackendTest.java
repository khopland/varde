package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.workflow.Backend.Message;
import io.github.khopland.varde.workflow.Backend.NewRun;
import io.github.khopland.varde.workflow.Values.Stored;
import java.time.Instant;
import java.util.Map;
import java.util.List;
import org.junit.jupiter.api.Test;

class BackendTest {

    /** The database may hand out the message before the clock of the node has reached the start: the message decides. */
    @Test
    void theMessageThatStartsARunLaterIsNotBeforeItsStart() {
        Instant start = Instant.parse("2026-12-22T10:00:00.123456789Z");
        NewRun run = new NewRun(RunStore.newId(start), "wf", "key", KeyUniqueness.WHILE_OPEN, null, null, false, 1, start,
            Stored.text("x"), start, Map.of());

        List<Message> messages = run.firstMessages(null);

        assertThat(messages).singleElement().satisfies(message -> {
            byte[] payload = message.draft().payload();
            assertThat(payload).isNotNull();
            assertThat(Journal.decode(payload)).singleElement()
                .satisfies(entry -> assertThat(entry.at()).isEqualTo(run.startsAt()));
        });
    }
}
