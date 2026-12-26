package io.github.khopland.varde.junit;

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
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Headers that go from a task to those it pushes. */
class HeaderPropagationTest {

    private static final HeaderKey<UUID> REQUEST = HeaderKey.ofUuid("request");
    private static final HeaderKey<Long> LOCAL = HeaderKey.ofLong("local");

    @VardeName("headers-hop")
    interface HopTopic extends TopicSpec<String> {}

    private static final class HopHandler implements HopTopic, TopicHandler<String> {
        private final Map<String, Map<String, String>> seen = new java.util.concurrent.ConcurrentHashMap<>();

        @Override
        public Decision handle(Task<String> task) {
            seen.put(task.identifier(), task.headers());
            switch (task.identifier()) {
                case "1" -> task.push(HopTopic.class, "2", "x");
                case "2" -> task.pushAll(List.of(
                    TaskDraft.of(HopTopic.class, "3", "x"),
                    TaskDraft.of(HopTopic.class, "other", "x").toBuilder().header(HeaderKey.TENANT_ID, "globex").build()));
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
                TopicScope.runWithHeader(LOCAL, 7L, () -> ext.varde().push(HopTopic.class, "1", "x"))));
        ext.tester().drain(HopTopic.class);

        Map<String, String> inherited = Map.of("tenant-id", "acme", "request", request.toString());
        assertThat(hops.seen.get("1")).containsAllEntriesOf(inherited).containsEntry("local", "7");
        assertThat(hops.seen.get("2")).isEqualTo(inherited);
        assertThat(hops.seen.get("3")).isEqualTo(inherited);
        assertThat(hops.seen.get("other")).isEqualTo(Map.of("tenant-id", "globex", "request", request.toString()));
    }

    @Test
    void withoutHeadersNothingIsAdded() {
        ext.varde().push(HopTopic.class, "1", "x");
        ext.tester().drain(HopTopic.class);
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
