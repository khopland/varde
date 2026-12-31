package io.github.khopland.varde;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.VardeAdmin.CompletedTask;
import io.github.khopland.varde.VardeAdmin.DeadLetterTask;
import io.github.khopland.varde.VardeAdmin.ManualTask;
import io.github.khopland.varde.VardeAdmin.Outcome;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** The types that the API gives out, which are classes with builders so that they can get more fields. */
class ApiValueTypesTest {

    private static final Instant NOW = Instant.parse("2026-12-31T12:00:00Z");
    private static final Map<String, String> SECRET = Map.of("authorization", "Bearer s3cret");
    private static final TopicRef<String> TOPIC = TopicRef.of("orders", String.class);

    private static DeadLetterTask.Builder deadLetter() {
        return DeadLetterTask.builder(1, "orders", "k", NOW, NOW).contentType("text").payload("card 4711".getBytes(StandardCharsets.UTF_8))
            .headers(SECRET).lastError("boom");
    }

    @Test
    void theirJsonHasTheFieldsThatTheyHadAsRecords() {
        assertThat(fields(deadLetter().build())).containsExactly("taskId", "topic", "identifier", "claims", "failures",
            "createdAt", "deadAt", "contentType", "payload", "headers", "lastError");
        assertThat(fields(CompletedTask.builder(1, "orders", "k", Outcome.SUCCEEDED, NOW, NOW).build())).containsExactly(
            "taskId", "topic", "identifier", "outcome", "claims", "failures", "createdAt", "completedAt", "lastError", "discardReason",
            "discardedBy");
        assertThat(fields(BatchInfo.builder(1, "import", BatchInfo.State.OPEN, NOW).build())).containsExactly("batchId", "name",
            "state", "total", "pending", "succeeded", "deadLettered", "cancelled", "filtered", "expired", "onCompleteTopic",
            "onCompleteIdentifier", "createdAt", "sealedAt", "completedAt", "key");
        assertThat(fields(AdminAction.builder(1, NOW, AdminAction.Kind.CANCEL, "node").build())).containsExactly("id", "at",
            "kind", "topic", "batchId", "who", "node", "detail", "tasks", "taskIds", "copyIds");
        assertThat(fields(Diagnostic.error("VRD-E1", "Broken").build())).containsExactly("code", "severity", "headline",
            "location", "summary", "comparisons", "notes", "fixes", "docPath", "since");
        assertThat(fields(TaskEvent.Run.builder("orders", 1, "k", NOW, NOW).build())).containsExactly("topic", "taskId", "identifier",
            "claimToken", "failures", "createdAt", "claimedAt", "parentId", "rootId", "headers", "systemMeta");
    }

    private static Collection<String> fields(Object value) {
        return JsonMapper.shared().valueToTree(value).propertyNames();
    }

    @Test
    void deadLettersWithTheSamePayloadAreEqual() {
        assertThat(deadLetter().build()).isEqualTo(deadLetter().build()).hasSameHashCodeAs(deadLetter().build());
        assertThat(deadLetter().payload(null).build()).isNotEqualTo(deadLetter().build());
    }

    @Test
    void payloadsAreCopiedInAndOut() {
        byte[] payload = {1, 2, 3};
        DeadLetterTask dead = deadLetter().payload(payload).build();
        ManualTask manual = ManualTask.builder("k").payload(payload).build();
        payload[0] = 9;
        assertThat(dead.payload()).containsExactly(1, 2, 3);
        assertThat(manual.payload()).containsExactly(1, 2, 3);
        dead.payload()[0] = 9;
        manual.payload()[0] = 9;
        assertThat(dead.payload()).containsExactly(1, 2, 3);
        assertThat(manual.payload()).containsExactly(1, 2, 3);
    }

    @Test
    void theirTextLeavesOutPayloadsAndTheValuesOfHeaders() {
        List<Object> values = List.of(deadLetter().build(),
            ManualTask.builder("k").payload("card 4711".getBytes(StandardCharsets.UTF_8)).headers(SECRET).build(),
            TaskEvent.Run.builder("orders", 1, "k", NOW, NOW).headers(SECRET).build(),
            TaskSelector.builder("orders").headers(SECRET).limit(1).build());
        assertThat(values).allSatisfy(value -> assertThat(value.toString()).contains("headers=[authorization]").doesNotContain("s3cret"));
        assertThat(values.subList(0, 2)).allSatisfy(value -> assertThat(value.toString()).contains("payload=9 bytes"));
    }

    @Test
    void anInterceptorCanTakeBackWhatADraftAskedFor() {
        TaskDraft<String> later = TaskDraft.builder(TOPIC, "k").delay(Duration.ofHours(1)).ttl(Duration.ofHours(2)).build();
        TaskDraft<String> now = later.toBuilder().noDelay().noTtl().build();
        assertThat(now.delay()).isNull();
        assertThat(now.ttl()).isNull();
        assertThat(TaskDraft.builder(TOPIC, "k").runAt(NOW).noDelay().build().runAt()).isNull();

        TaskDraft<String> debounced = TaskDraft.builder(TOPIC, "k").debounce(Duration.ofSeconds(1), Duration.ofSeconds(5)).build();
        TaskDraft<String> plain = debounced.toBuilder().noDebounce().dedupKey("once").build();
        assertThat(plain.debounceQuietPeriod()).isNull();
        assertThat(plain.insertion()).isEqualTo(Insertion.APPEND);
        TaskDraft<String> merged = TaskDraft.builder(TOPIC, "k").payload("x").debounce(Duration.ofSeconds(1), Duration.ofSeconds(5))
            .coalesce((a, b) -> a + b).build();
        assertThat(merged.toBuilder().noDebounce().build().insertion()).isEqualTo(Insertion.APPEND);
        assertThat(merged.toBuilder().replace().noDebounce().build().insertion()).isEqualTo(Insertion.REPLACE);
        assertThat(debounced.toBuilder().replace().noDebounce().build().insertion()).isEqualTo(Insertion.REPLACE);
        assertThat(TaskDraft.builder(TOPIC, "k").insertion(Insertion.REPLACE).noDebounce().build().insertion()).isEqualTo(Insertion.REPLACE);
    }

    @Test
    void aTaskCanBeADeadLetterForAReasonWithoutAnException() {
        assertThat(Decision.deadLetter("no such customer")).isInstanceOfSatisfying(Decision.DeadLetter.class,
            decision -> assertThat(decision.cause()).hasMessage("no such customer"));
    }

    /** An application that adds Jackson still has tasks and dead letters from before. */
    @Test
    @SuppressWarnings("unchecked")
    void jacksonReadsTheTextThatWasPushedBeforeIt() {
        var codec = (PayloadCodec<String>) new JacksonPayloadCodecs(JsonMapper.shared()).codecFor(TypeRef.of(String.class));
        byte[] text = PayloadCodecs.STRING_CODEC.encode("say \"hello\"");
        assertThat(codec.decode(text, "text")).isEqualTo("say \"hello\"");
        assertThat(codec.contentType()).isEqualTo("json");
        assertThat(codec.decode(codec.encode("say \"hello\""), "json")).isEqualTo("say \"hello\"");
    }
}
