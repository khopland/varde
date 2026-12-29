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

/** The tester takes a {@code TopicRef} as well as a topic name ({@code String}). */
class VardeTesterTopicHandlesTest {

    static final TopicRef<String> ORDERS_TOPIC = TopicRef.of("orders", String.class);
    interface OrdersTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return ORDERS_TOPIC; }
    }

    static final TopicRef<Void> NOTIFY_TOPIC = TopicRef.keyOnly("notify");

    static final TopicRef<Void> JOBS_TOPIC = TopicRef.keyOnly("jobs");

    private final List<String> notified = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .handler(new OrdersTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                return Decision.next(NOTIFY_TOPIC);
            }
        })
        .topic(NOTIFY_TOPIC, o -> o.concurrency(1).pollInterval(Duration.ofMillis(20)), task -> {
            notified.add(task.identifier());
            return Decision.success();
        })
        .topic(JOBS_TOPIC, o -> o.concurrency(1).retryPolicy(RetryPolicy.none()).pollInterval(Duration.ofMillis(20)),
            _ -> Decision.success()));

    @Test
    void followsAChainByTopicName() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        Topic<String> orders = varde.topic(ORDERS_TOPIC);
        Topic<Void> notify = varde.topic(NOTIFY_TOPIC);

        orders.push("ord-1", "payload-1");
        tester.assertPushed(orders.name(), 1);
        assertThat(tester.pushedPayloads(ORDERS_TOPIC)).containsExactly("payload-1");
        tester.assertNothingPushed(notify.name());

        // Drain only the first hop; downstream push is staged and stays queued
        tester.drainOnly(orders.name());
        tester.assertSucceeded(orders.name(), "ord-1");
        tester.assertPushed(notify.name(), 1);
        assertThat(tester.pushedIdentifiers(notify.name())).containsExactly("ord-1");
        assertThat(notified).isEmpty();

        // Now drain the second hop and assert full lineage by topic name
        tester.drain(notify.name());
        tester.assertSucceeded(notify.name(), "ord-1");
        assertThat(notified).containsExactly("ord-1");
        assertThat(tester.lineage(orders.name(), "ord-1"))
            .extracting(s -> s.topic() + ":" + s.identifier() + ":" + s.state())
            .containsExactly("orders:ord-1:succeeded", "notify:ord-1:succeeded");
        tester.assertNoDeadLetters(orders.name());
        tester.assertNoDeadLetters(notify.name());
    }

    @Test
    void followsAChainByTopicRef() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        varde.push(ORDERS_TOPIC, "ord-2", "payload-2");
        tester.assertPushed(ORDERS_TOPIC, 1);
        assertThat(tester.pushedPayloads(ORDERS_TOPIC)).containsExactly("payload-2");
        tester.assertNothingPushed(NOTIFY_TOPIC);

        tester.drainOnly(ORDERS_TOPIC);
        tester.assertSucceeded(ORDERS_TOPIC, "ord-2");
        tester.assertPushed(NOTIFY_TOPIC, 1);
        assertThat(tester.pushedIdentifiers(NOTIFY_TOPIC)).containsExactly("ord-2");
        assertThat(notified).isEmpty();

        tester.drain(NOTIFY_TOPIC);
        tester.assertSucceeded(NOTIFY_TOPIC, "ord-2");
        assertThat(notified).containsExactly("ord-2");
        assertThat(tester.lineage(ORDERS_TOPIC, "ord-2"))
            .extracting(s -> s.topic() + ":" + s.identifier() + ":" + s.state())
            .containsExactly("orders:ord-2:succeeded", "notify:ord-2:succeeded");
        tester.assertNoDeadLetters(ORDERS_TOPIC);
        tester.assertNoDeadLetters(NOTIFY_TOPIC);
    }

    @Test
    void injectsFailuresByTopicNameAndByTopicRef() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();
        Topic<Void> jobs = varde.topic(JOBS_TOPIC);

        tester.failNext(jobs.name(), 1, new IllegalStateException("injected"));
        assertThat(tester.pendingInjectedFailures(jobs.name())).isEqualTo(1);
        jobs.push("job-fail");

        tester.drain(jobs.name());
        tester.assertDeadLettered(jobs.name(), "job-fail", err -> err.contains("injected"));
        assertThat(tester.pendingInjectedFailures(jobs.name())).isZero();

        tester.failNext(JOBS_TOPIC, 1, new IllegalStateException("injected-by-ref"));
        assertThat(tester.pendingInjectedFailures(JOBS_TOPIC)).isEqualTo(1);
        varde.push(JOBS_TOPIC, "job-ref-fail");

        tester.drain(JOBS_TOPIC);
        tester.assertDeadLettered(JOBS_TOPIC, "job-ref-fail", err -> err.contains("injected-by-ref"));
        assertThat(tester.pendingInjectedFailures(JOBS_TOPIC)).isZero();
    }
}
