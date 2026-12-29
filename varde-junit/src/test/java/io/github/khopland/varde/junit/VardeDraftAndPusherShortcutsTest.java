package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end tests for {@link Varde#draft} and {@link Varde.Pusher} {@link TopicRef} shortcuts. */
class VardeDraftAndPusherShortcutsTest {

    static final TopicRef<String> ORDERS = TopicRef.of("dx-orders", String.class);
    static final TopicRef<String> DOWNSTREAM = TopicRef.of("dx-downstream", String.class);
    static final TopicRef<Void> NOTIFY = TopicRef.keyOnly("dx-notify");

    private final Map<String, String> receivedOrders = new ConcurrentHashMap<>();
    private final Map<String, Map<String, String>> receivedHeaders = new ConcurrentHashMap<>();
    private final Map<String, String> receivedDownstream = new ConcurrentHashMap<>();
    private final Map<String, Map<String, String>> downstreamHeaders = new ConcurrentHashMap<>();
    private final List<String> receivedNotify = new CopyOnWriteArrayList<>();
    private final AtomicReference<PushResult> stagedResult = new AtomicReference<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .defaultTopicOptions(o -> o
            .replaceable(true)
            .concurrency(1)
            .retryPolicy(RetryPolicy.none())
            .pollInterval(Duration.ofMillis(20)))
        .topic(ORDERS, task -> {
            receivedOrders.put(task.identifier(), task.payload() != null ? task.payload() : "");
            receivedHeaders.put(task.identifier(), task.headers());

            if ("stage-ok".equals(task.identifier())) {
                PushResult r1 = this.ext.varde().draft(DOWNSTREAM, task.identifier())
                    .payload("from-" + task.payload())
                    .header("origin", "handler")
                    .delay(Duration.ofMinutes(5))
                    .push();
                PushResult r2 = this.ext.varde().draft(NOTIFY, task.identifier())
                    .header("notify", "yes")
                    .push();
                stagedResult.set(r1 != null ? r1 : r2);
                return Decision.success();
            }
            if ("stage-fail".equals(task.identifier())) {
                PushResult r = this.ext.varde().draft(DOWNSTREAM, task.identifier(), "should-rollback")
                    .header("origin", "failed-handler")
                    .push();
                stagedResult.set(r);
                return Decision.deadLetter(new IllegalStateException("abort"));
            }
            return Decision.success();
        })
        .topic(DOWNSTREAM, task -> {
            receivedDownstream.put(task.identifier(), task.payload() != null ? task.payload() : "");
            downstreamHeaders.put(task.identifier(), task.headers());
            return Decision.success();
        })
        .topic(NOTIFY, task -> {
            receivedNotify.add(task.identifier());
            return Decision.success();
        }));

    @Test
    void vardeDraftOutsideHandlerPushesDirectlyWithOptions() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        PushResult first = varde.draft(ORDERS, "ord-1")
            .payload("initial")
            .header("source", "api")
            .delay(Duration.ofMinutes(10))
            .dedupKey("dedup-ord-1")
            .push();
        assertThat(first).isNotNull();
        assertThat(first.status()).isEqualTo(PushResult.Status.ENQUEUED);

        PushResult deduped = varde.draft(ORDERS, "ord-1", "duplicate")
            .dedupKey("dedup-ord-1")
            .push();
        assertThat(deduped).isNotNull();
        assertThat(deduped.status()).isEqualTo(PushResult.Status.DEDUPLICATED);
        assertThat(deduped.taskId()).isEqualTo(first.taskId());

        PushResult keyDraft = varde.draft(NOTIFY, "n-1")
            .header("kind", "key-only")
            .push();
        assertThat(keyDraft).isNotNull();
        assertThat(keyDraft.status()).isEqualTo(PushResult.Status.ENQUEUED);

        // Delayed order is scheduled and does not run yet; key-only notify runs immediately
        assertThat(varde.admin().topic(ORDERS).stats().scheduled()).isEqualTo(1);
        assertThat(tester.step(ORDERS)).isZero();
        assertThat(receivedOrders).isEmpty();

        tester.drainOnly(NOTIFY);
        assertThat(receivedNotify).containsExactly("n-1");

        // Advance clock past delay and step
        tester.advanceClock(Duration.ofMinutes(10));
        assertThat(tester.step(ORDERS)).isEqualTo(1);
        assertThat(receivedOrders).containsEntry("ord-1", "initial");
        assertThat(receivedHeaders.get("ord-1")).containsEntry("source", "api");
    }

    @Test
    void vardeDraftInsideHandlerStagesAtomicallyOntoTopicScope() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        // Failing handler: staged draft must roll back and never appear downstream
        varde.push(ORDERS, "stage-fail", "bad");
        tester.drainOnly(ORDERS);
        tester.assertDeadLettered(ORDERS, "stage-fail");
        assertThat(stagedResult.get()).isNull();
        tester.assertNothingPushed(DOWNSTREAM);

        // Succeeding handler: staged drafts commit atomically with lineage, headers, and delay
        varde.push(ORDERS, "stage-ok", "good");
        tester.drainOnly(ORDERS);
        tester.assertSucceeded(ORDERS, "stage-ok");
        assertThat(stagedResult.get()).isNull();

        tester.assertPushed(DOWNSTREAM, 1);
        tester.assertPushed(NOTIFY, 1);

        // Downstream was delayed by 5 minutes
        assertThat(varde.admin().topic(DOWNSTREAM).stats().scheduled()).isEqualTo(1);
        assertThat(tester.step(DOWNSTREAM)).isZero();
        assertThat(receivedDownstream).isEmpty();

        tester.advanceClock(Duration.ofMinutes(5));
        assertThat(tester.step(DOWNSTREAM)).isEqualTo(1);
        tester.drain(NOTIFY);

        assertThat(receivedDownstream).containsEntry("stage-ok", "from-good");
        assertThat(downstreamHeaders.get("stage-ok")).containsEntry("origin", "handler");
        assertThat(receivedNotify).containsExactly("stage-ok");
        assertThat(tester.lineage(ORDERS, "stage-ok"))
            .extracting(s -> s.topic() + ":" + s.identifier() + ":" + s.state())
            .containsExactlyInAnyOrder(
                "dx-orders:stage-ok:succeeded",
                "dx-downstream:stage-ok:succeeded",
                "dx-notify:stage-ok:succeeded");
    }

    @Test
    void pusherTopicRefShortcutsRespectTransactionAndOptions() throws Exception {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        // Rolled-back transaction leaves nothing queued
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            Varde.Pusher pusher = varde.on(conn);
            pusher.push(ORDERS, "rb-1", "nope");
            pusher.push(NOTIFY, "rb-k");
            pusher.draft(ORDERS, "rb-2", "nope2").header("k", "v").push();
            conn.rollback();
        }
        tester.assertNothingPushed(ORDERS);
        tester.assertNothingPushed(NOTIFY);

        // Committed transaction exercises push, replace, coalesce, and draft for typed and key-only topics
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            Varde.Pusher pusher = varde.on(conn);

            PushResult p1 = pusher.push(ORDERS, "c-replace", "v1");
            assertThat(p1.status()).isEqualTo(PushResult.Status.ENQUEUED);

            PushResult p2 = pusher.replace(ORDERS, "c-replace", "v2");
            assertThat(p2.status()).isEqualTo(PushResult.Status.ENQUEUED);

            PushResult c1 = pusher.coalesce(ORDERS, "c-coal", "first");
            PushResult c2 = pusher.coalesce(ORDERS, "c-coal", "second");
            assertThat(c1.status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(c2.status()).isEqualTo(PushResult.Status.COALESCED);

            PushResult d1 = pusher.draft(ORDERS, "c-draft")
                .payload("drafted")
                .header("tx", "explicit")
                .dedupKey("tx-dedup")
                .push();
            PushResult d2 = pusher.draft(ORDERS, "c-draft", "ignored")
                .dedupKey("tx-dedup")
                .push();
            assertThat(d1.status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(d2.status()).isEqualTo(PushResult.Status.DEDUPLICATED);

            PushResult k1 = pusher.push(NOTIFY, "nk-replace");
            PushResult k2 = pusher.replace(NOTIFY, "nk-replace");
            PushResult kc1 = pusher.coalesce(NOTIFY, "nk-coal");
            PushResult kc2 = pusher.coalesce(NOTIFY, "nk-coal");
            PushResult kd = pusher.draft(NOTIFY, "nk-draft").header("k", "v").push();
            assertThat(k1.status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(k2.status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(kc1.status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(kc2.status()).isEqualTo(PushResult.Status.COALESCED);
            assertThat(kd.status()).isEqualTo(PushResult.Status.ENQUEUED);

            conn.commit();
            pusher.afterCommit();
        }

        tester.drain(ORDERS);
        tester.drain(NOTIFY);

        assertThat(receivedOrders).containsOnly(
            Map.entry("c-replace", "v2"),
            Map.entry("c-coal", "second"),
            Map.entry("c-draft", "drafted"));
        assertThat(receivedHeaders.get("c-draft")).containsEntry("tx", "explicit");
        assertThat(receivedNotify).containsExactlyInAnyOrder("nk-replace", "nk-coal", "nk-draft");
    }
}
