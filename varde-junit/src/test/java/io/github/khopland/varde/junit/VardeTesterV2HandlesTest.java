package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class VardeTesterV2HandlesTest {

    static final TopicRef<String> V2_ORDERS_TOPIC = TopicRef.of("v2-orders", String.class);
    interface V2OrdersTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return V2_ORDERS_TOPIC; }
    }

    static final TopicRef<Void> V2_NOTIFY_TOPIC = TopicRef.keyOnly("v2-notify");

    static final TopicRef<Void> V2_JOBS_TOPIC = TopicRef.keyOnly("v2-jobs");

    private final List<String> notified = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .handler(new V2OrdersTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                return Decision.next(V2_NOTIFY_TOPIC);
            }
        })
        .topic(V2_NOTIFY_TOPIC, o -> o.concurrency(1).pollInterval(Duration.ofMillis(20)), task -> {
            notified.add(task.identifier());
            return Decision.success();
        })
        .topic(V2_JOBS_TOPIC, o -> o.concurrency(1).retryPolicy(RetryPolicy.none()).pollInterval(Duration.ofMillis(20)),
            _ -> Decision.success()));

    @Test
    void supportsTopicHandleChainingAndLineage() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        Topic<String> orders = varde.topic(V2_ORDERS_TOPIC);
        Topic<Void> notify = varde.topic(V2_NOTIFY_TOPIC);

        orders.push("ord-1", "payload-1");
        tester.assertPushed(orders, 1);
        assertThat(tester.pushedPayloads(orders)).containsExactly("payload-1");
        tester.assertNothingPushed(notify);

        // Drain only the first hop; downstream push is staged and stays queued
        tester.drainOnly(orders);
        tester.assertSucceeded(orders, "ord-1");
        tester.assertPushed(notify, 1);
        assertThat(tester.pushedIdentifiers(notify)).containsExactly("ord-1");
        assertThat(notified).isEmpty();

        // Now drain the second hop and assert full lineage from the root Topic handle
        tester.drain(notify);
        tester.assertSucceeded(notify, "ord-1");
        assertThat(notified).containsExactly("ord-1");
        assertThat(tester.lineage(orders, "ord-1"))
            .extracting(s -> s.topic() + ":" + s.identifier() + ":" + s.state())
            .containsExactly("v2-orders:ord-1:succeeded", "v2-notify:ord-1:succeeded");
        tester.assertNoDeadLetters(orders);
        tester.assertNoDeadLetters(notify);
    }

    @Test
    void supportsTopicSpecClassOverloadsForChainingAndLineage() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        varde.push(V2_ORDERS_TOPIC, "ord-2", "payload-2");
        tester.assertPushed(V2_ORDERS_TOPIC, 1);
        assertThat(tester.pushedPayloads(V2_ORDERS_TOPIC)).containsExactly("payload-2");
        tester.assertNothingPushed(V2_NOTIFY_TOPIC);

        tester.drainOnly(V2_ORDERS_TOPIC);
        tester.assertSucceeded(V2_ORDERS_TOPIC, "ord-2");
        tester.assertPushed(V2_NOTIFY_TOPIC, 1);
        assertThat(tester.pushedIdentifiers(V2_NOTIFY_TOPIC)).containsExactly("ord-2");
        assertThat(notified).isEmpty();

        tester.drain(V2_NOTIFY_TOPIC);
        tester.assertSucceeded(V2_NOTIFY_TOPIC, "ord-2");
        assertThat(notified).containsExactly("ord-2");
        assertThat(tester.lineage(V2_ORDERS_TOPIC, "ord-2"))
            .extracting(s -> s.topic() + ":" + s.identifier() + ":" + s.state())
            .containsExactly("v2-orders:ord-2:succeeded", "v2-notify:ord-2:succeeded");
        tester.assertNoDeadLetters(V2_ORDERS_TOPIC);
        tester.assertNoDeadLetters(V2_NOTIFY_TOPIC);
    }

    @Test
    void supportsFaultInjectionAndDeadLetterAssertionsOnTopicAndSpecHandles() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();
        Topic<Void> jobs = varde.topic(V2_JOBS_TOPIC);

        tester.failNext(jobs, 1, new IllegalStateException("injected-v2-boom"));
        assertThat(tester.pendingInjectedFailures(jobs)).isEqualTo(1);
        jobs.push("job-fail");

        tester.drain(jobs);
        tester.assertDeadLettered(jobs, "job-fail", err -> err.contains("injected-v2-boom"));
        assertThat(tester.pendingInjectedFailures(jobs)).isZero();

        tester.failNext(V2_JOBS_TOPIC, 1, new IllegalStateException("injected-spec-boom"));
        assertThat(tester.pendingInjectedFailures(V2_JOBS_TOPIC)).isEqualTo(1);
        varde.push(V2_JOBS_TOPIC, "job-spec-fail");

        tester.drain(V2_JOBS_TOPIC);
        tester.assertDeadLettered(V2_JOBS_TOPIC, "job-spec-fail", err -> err.contains("injected-spec-boom"));
        assertThat(tester.pendingInjectedFailures(V2_JOBS_TOPIC)).isZero();
    }
}
