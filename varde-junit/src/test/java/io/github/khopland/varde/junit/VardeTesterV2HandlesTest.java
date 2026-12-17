package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class VardeTesterV2HandlesTest {

    @VardeName("v2-orders")
    interface V2OrdersTopic extends TopicHandler<String> {}

    @VardeName("v2-notify")
    interface V2NotifyTopic extends KeyTopicHandler {}

    @VardeName("v2-jobs")
    interface V2JobsTopic extends KeyTopicHandler {}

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
                return Decision.next(V2NotifyTopic.class);
            }
        })
        .handler(new V2NotifyTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(String identifier) {
                notified.add(identifier);
                return Decision.success();
            }
        })
        .handler(new V2JobsTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1)
                    .retryPolicy(RetryPolicy.none())
                    .pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(String identifier) {
                return Decision.success();
            }
        }));

    @Test
    void supportsTopicHandleChainingAndLineage() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();

        Topic<String> orders = varde.topic(V2OrdersTopic.class);
        Topic<Void> notify = varde.topic(V2NotifyTopic.class);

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

        varde.push(V2OrdersTopic.class, "ord-2", "payload-2");
        tester.assertPushed(V2OrdersTopic.class, 1);
        assertThat(tester.pushedPayloads(V2OrdersTopic.class)).containsExactly("payload-2");
        tester.assertNothingPushed(V2NotifyTopic.class);

        tester.drainOnly(V2OrdersTopic.class);
        tester.assertSucceeded(V2OrdersTopic.class, "ord-2");
        tester.assertPushed(V2NotifyTopic.class, 1);
        assertThat(tester.pushedIdentifiers(V2NotifyTopic.class)).containsExactly("ord-2");
        assertThat(notified).isEmpty();

        tester.drain(V2NotifyTopic.class);
        tester.assertSucceeded(V2NotifyTopic.class, "ord-2");
        assertThat(notified).containsExactly("ord-2");
        assertThat(tester.lineage(V2OrdersTopic.class, "ord-2"))
            .extracting(s -> s.topic() + ":" + s.identifier() + ":" + s.state())
            .containsExactly("v2-orders:ord-2:succeeded", "v2-notify:ord-2:succeeded");
        tester.assertNoDeadLetters(V2OrdersTopic.class);
        tester.assertNoDeadLetters(V2NotifyTopic.class);
    }

    @Test
    void supportsFaultInjectionAndDeadLetterAssertionsOnTopicAndSpecHandles() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();
        Topic<Void> jobs = varde.topic(V2JobsTopic.class);

        tester.failNext(jobs, 1, new IllegalStateException("injected-v2-boom"));
        assertThat(tester.pendingInjectedFailures(jobs)).isEqualTo(1);
        jobs.push("job-fail");

        tester.drain(jobs);
        tester.assertDeadLettered(jobs, "job-fail", err -> err.contains("injected-v2-boom"));
        assertThat(tester.pendingInjectedFailures(jobs)).isZero();

        tester.failNext(V2JobsTopic.class, 1, new IllegalStateException("injected-spec-boom"));
        assertThat(tester.pendingInjectedFailures(V2JobsTopic.class)).isEqualTo(1);
        varde.push(V2JobsTopic.class, "job-spec-fail");

        tester.drain(V2JobsTopic.class);
        tester.assertDeadLettered(V2JobsTopic.class, "job-spec-fail", err -> err.contains("injected-spec-boom"));
        assertThat(tester.pendingInjectedFailures(V2JobsTopic.class)).isZero();
    }
}
