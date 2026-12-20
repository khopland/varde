package io.github.khopland.varde.junit;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeName;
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

    @VardeName("ext-plain")
    interface PlainTopic extends TopicHandler<String> {}

    @VardeName("ext-tagged")
    interface TaggedTopic extends TopicHandler<String> {}

    @VardeName("ext-batch-member")
    interface BatchMemberTopic extends TopicHandler<String> {}

    @VardeName("ext-batch-done")
    interface BatchDoneTopic extends TopicHandler<String> {}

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
        .handler((PlainTopic) task -> {
            if (task.payload() != null) {
                plainSeen.add(task.payload());
            }
            return Decision.success();
        })
        .handler((TaggedTopic) task -> {
            if (task.payload() != null) {
                taggedSeen.add(task.payload());
            }
            return Decision.success();
        })
        .handler((BatchMemberTopic) task -> Decision.success())
        .handler((BatchDoneTopic) task -> {
            doneHeaders.add(task.headers());
            return Decision.success();
        })
    );

    @Test
    void topicAwareCodecAndContentTypeDecodeWorkEndToEnd() {
        ext.varde().push(TaskDraft.of(PlainTopic.class, "p1", "hello-plain"));
        ext.varde().push(TaskDraft.of(TaggedTopic.class, "t1", "hello-tagged"));

        ext.tester().drain(PlainTopic.class);
        ext.tester().drain(TaggedTopic.class);

        assertThat(plainSeen).containsExactly("hello-plain");
        assertThat(taggedSeen).containsExactly("hello-tagged");
        assertThat(seenContentTypes).containsExactly("text+tagged");
    }

    @Test
    void batchOnCompleteDraftRunsThroughPushInterceptor() {
        ext.varde().batches().pushAll(
            "intercepted-batch",
            List.of(TaskDraft.of(BatchMemberTopic.class, "m1", "ok")),
            TaskDraft.of(BatchDoneTopic.class, "done-1", "finished")
        );

        ext.tester().drain(BatchMemberTopic.class);
        ext.tester().drain(BatchDoneTopic.class);

        assertThat(doneHeaders).hasSize(1);
        assertThat(doneHeaders.getFirst()).containsEntry("tenant", "acme");
    }
}
