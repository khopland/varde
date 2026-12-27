package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.extension.PushInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies topic-aware and content-type-aware {@link PayloadCodec}/{@link PayloadCodecs} hooks
 * and {@link PushInterceptor} execution on batch {@code onComplete} drafts.
 */
class ExtensibilityHooksTest {

    static final TopicRef<String> PLAIN_TOPIC = TopicRef.of("ext-plain", String.class);

    static final TopicRef<String> TAGGED_TOPIC = TopicRef.of("ext-tagged", String.class);

    static final TopicRef<String> BATCH_MEMBER_TOPIC = TopicRef.of("ext-batch-member", String.class);

    static final TopicRef<String> BATCH_DONE_TOPIC = TopicRef.of("ext-batch-done", String.class);

    private final List<String> plainSeen = new CopyOnWriteArrayList<>();
    private final List<String> taggedSeen = new CopyOnWriteArrayList<>();
    private final List<String> seenContentTypes = new CopyOnWriteArrayList<>();
    private final List<Map<String, String>> doneHeaders = new CopyOnWriteArrayList<>();

    private final PayloadCodec<String> taggedCodec = new PayloadCodec<>() {
        @Override
        public String contentType() {
            return "text+tagged";
        }

        @Override
        public byte[] encode(String payload) {
            return ("ENC:" + payload).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String decode(byte[] bytes) {
            throw new AssertionError("Expected decode(bytes, contentType) to be called");
        }

        @Override
        public String decode(byte[] bytes, String contentType) {
            seenContentTypes.add(contentType);
            String raw = new String(bytes, StandardCharsets.UTF_8);
            return "text+tagged".equals(contentType) && raw.startsWith("ENC:") ? raw.substring(4) : raw;
        }
    };

    private final PayloadCodecs topicAwareCodecs = new PayloadCodecs() {
        @Override
        public @Nullable PayloadCodec<?> codecFor(TypeRef<?> type) {
            return null;
        }

        @Override
        public @Nullable PayloadCodec<?> codecFor(String topic, TypeRef<?> type) {
            if ("ext-tagged".equals(topic) && type.type() == String.class) {
                return taggedCodec;
            }
            return null;
        }
    };

    private final TopicExtension tenantStampingExtension = new TopicExtension() {
        @Override
        public String name() {
            return "tenant-stamper";
        }

        @Override
        public PushInterceptor pushInterceptor(String topic, @Nullable TopicOptions options) {
            return (draft, ctx) -> draft.toBuilder().header("tenant", "acme").build();
        }
    };

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .codecs(topicAwareCodecs)
        .extension(tenantStampingExtension)
        .topic(PLAIN_TOPIC, task -> {
            if (task.payload() != null) {
                plainSeen.add(task.payload());
            }
            return Decision.success();
        })
        .topic(TAGGED_TOPIC, task -> {
            if (task.payload() != null) {
                taggedSeen.add(task.payload());
            }
            return Decision.success();
        })
        .topic(BATCH_MEMBER_TOPIC, task -> Decision.success())
        .topic(BATCH_DONE_TOPIC, task -> {
            doneHeaders.add(task.headers());
            return Decision.success();
        })
    );

    @Test
    void topicAwareCodecAndContentTypeDecodeWorkEndToEnd() {
        ext.varde().push(TaskDraft.of(PLAIN_TOPIC, "p1", "hello-plain"));
        ext.varde().push(TaskDraft.of(TAGGED_TOPIC, "t1", "hello-tagged"));

        ext.tester().drain(PLAIN_TOPIC);
        ext.tester().drain(TAGGED_TOPIC);

        assertThat(plainSeen).containsExactly("hello-plain");
        assertThat(taggedSeen).containsExactly("hello-tagged");
        assertThat(seenContentTypes).containsExactly("text+tagged");
    }

    @Test
    void batchOnCompleteDraftRunsThroughPushInterceptor() {
        ext.varde().batches().pushAll(
            "intercepted-batch",
            List.of(TaskDraft.of(BATCH_MEMBER_TOPIC, "m1", "ok")),
            TaskDraft.of(BATCH_DONE_TOPIC, "done-1", "finished")
        );

        ext.tester().drain(BATCH_MEMBER_TOPIC);
        ext.tester().drain(BATCH_DONE_TOPIC);

        assertThat(doneHeaders).hasSize(1);
        assertThat(doneHeaders.getFirst()).containsEntry("tenant", "acme");
    }
}
