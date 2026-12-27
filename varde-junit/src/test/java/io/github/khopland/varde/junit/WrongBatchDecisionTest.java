package io.github.khopland.varde.junit;

import java.util.Map;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicRef;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** A batch handler that takes a number of its own for the id of a task. */
class WrongBatchDecisionTest {

    static final TopicRef<String> CHARGES = TopicRef.of("charges", String.class);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.batchTopic(CHARGES, options -> options.retryPolicy(RetryPolicy.none()),
            _ -> Map.of(-7L, Decision.filtered("refused"))));

    @Test
    void theTaskThatTheDecisionWasMeantForDoesNotSucceed() {
        ext.varde().push(CHARGES, "card-1", "x");

        ext.tester().drain(CHARGES);

        ext.tester().assertDeadLettered(CHARGES, "card-1", error -> error.contains("not in the batch: [-7]"));
    }
}
