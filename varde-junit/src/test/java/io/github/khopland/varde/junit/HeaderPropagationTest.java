package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicScope;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Headers that go from a task to those it pushes. */
class HeaderPropagationTest {

    private static final HeaderKey<UUID> REQUEST = HeaderKey.ofUuid("request");
    private static final HeaderKey<Long> LOCAL = HeaderKey.ofLong("local");

    static final TopicRef<String> HOP_TOPIC = TopicRef.of("headers-hop", String.class);

    private final class HopHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return HOP_TOPIC; }
        private final Map<String, Map<String, String>> seen = new java.util.concurrent.ConcurrentHashMap<>();

        @Override
        public Decision handle(Task<String> task) {
            seen.put(task.identifier(), task.headers());
            switch (task.identifier()) {
                case "1" -> task.push(HOP_TOPIC, "2", "x");
                case "2" -> task.pushAll(List.of(
                    TaskDraft.of(HOP_TOPIC, "3", "x"),
                    TaskDraft.of(HOP_TOPIC, "other", "x").toBuilder().header(HeaderKey.TENANT_ID, "globex").build()));
                case "scoped" -> TopicScope.runWithHeader(LOCAL, 8L, () -> {
                    ext.varde().push(TaskDraft.of(HOP_TOPIC, "by the node", "x"));
                    task.push(HOP_TOPIC, "by the task", "x");
                });
                default -> { }
            }
            return Decision.success();
        }
    }

    private final HopHandler hops = new HopHandler();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .configure(b -> b.handler(hops).propagateHeaders(HeaderKey.TENANT_ID, REQUEST));

    @Test
    void registeredHeadersGoAlongEachHop() {
        UUID request = UUID.randomUUID();
        TopicScope.runWithHeader(HeaderKey.TENANT_ID, "acme", () ->
            TopicScope.runWithHeader(REQUEST, request, () ->
                TopicScope.runWithHeader(LOCAL, 7L, () -> ext.varde().push(HOP_TOPIC, "1", "x"))));
        ext.tester().drain(HOP_TOPIC);

        Map<String, String> inherited = Map.of("tenant-id", "acme", "request", request.toString());
        assertThat(hops.seen.get("1")).containsAllEntriesOf(inherited).containsEntry("local", "7");
        assertThat(hops.seen.get("2")).isEqualTo(inherited);
        assertThat(hops.seen.get("3")).isEqualTo(inherited);
        assertThat(hops.seen.get("other")).isEqualTo(Map.of("tenant-id", "globex", "request", request.toString()));
    }

    /** A push in a handler that does not go through the task belongs to the task all the same. */
    @Test
    void headersOfTheTaskAndOfTheScopeGoTogether() {
        TopicScope.runWithHeader(HeaderKey.TENANT_ID, "acme", () -> ext.varde().push(HOP_TOPIC, "scoped", "x"));
        ext.tester().drain(HOP_TOPIC);
        for (String how : List.of("by the node", "by the task")) {
            assertThat(hops.seen.get(how)).as(how).isEqualTo(Map.of("tenant-id", "acme", "local", "8"));
        }
    }

    @Test
    void withoutHeadersNothingIsAdded() {
        ext.varde().push(HOP_TOPIC, "1", "x");
        ext.tester().drain(HOP_TOPIC);
        assertThat(hops.seen).hasSize(4);
        assertThat(hops.seen.get("3")).isEmpty();
    }

    @Test
    void aTaskReadsAKeyAsItsType() {
        UUID request = UUID.randomUUID();
        TestTask<String> task = TestTask.of("t", "x").withHeader(REQUEST, request).withHeader("local", "abc");
        assertThat(task.header(REQUEST)).contains(request);
        assertThat(task.requireHeader(REQUEST)).isEqualTo(request);
        assertThat(task.header(HeaderKey.TENANT_ID)).isEmpty();
        assertThatThrownBy(() -> task.requireHeader(HeaderKey.TENANT_ID))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("tenant-id");
        assertThatThrownBy(() -> task.header(LOCAL)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("local");
    }

    @Test
    void keysOfTheUsualTypes() {
        enum Plan { FREE, PAID }
        HeaderKey<Plan> plan = HeaderKey.ofEnum("plan", Plan.class);
        assertThat(plan.decode(plan.encode(Plan.PAID))).isEqualTo(Plan.PAID);
        assertThat(HeaderKey.ofInt("n").decode("12")).isEqualTo(12);
        assertThat(HeaderKey.ofString("a")).isEqualTo(HeaderKey.ofString("a").withMdcKey("b"));
        List<Throwable> thrown = new CopyOnWriteArrayList<>();
        for (Runnable bad : List.<Runnable>of(() -> HeaderKey.ofString(" "), () -> plan.decode("GOLD"))) {
            try {
                bad.run();
            } catch (IllegalArgumentException e) {
                thrown.add(e);
            }
        }
        assertThat(thrown).hasSize(2);
    }
}
