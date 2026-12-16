package io.github.khopland.varde.junit;

import java.time.Duration;
import java.time.Year;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopic;
import io.github.khopland.varde.KeyTopicFamily;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicFamily;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeBinding;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeTesterV2HandlesTest {

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing();

    @Test
    void supportsTopicKeyTopicChainingAndLineage() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();
        TopicOptions fast = TopicOptions.builder().concurrency(1).pollInterval(Duration.ofMillis(20)).build();

        Topic<String> orders = varde.topic("v2-orders", String.class, fast);
        KeyTopic notify = varde.keyTopic("v2-notify", fast);
        List<String> notified = new CopyOnWriteArrayList<>();

        try (VardeBinding _ = VardeBinding.of(
            orders.handle(task -> {
                notify.sameKey();
                return Decision.success();
            }),
            notify.handle(task -> {
                notified.add(task.identifier());
                return Decision.success();
            })
        )) {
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
    }

    @Test
    void supportsTopicFamilyAndKeyTopicFamilyHelpers() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();
        TopicOptions fast = TopicOptions.builder().concurrency(1).pollInterval(Duration.ofMillis(20)).build();

        TopicFamily<Year, String> invoices = varde.yearlyTopic("v2-invoices", String.class)
            .options(fast)
            .keys(Year.of(2025));
        KeyTopicFamily<Year> archive = varde.yearlyKeyTopic("v2-archive")
            .options(fast)
            .keys(Year.of(2025));
        List<String> archived = new CopyOnWriteArrayList<>();

        try (VardeBinding _ = VardeBinding.of(
            invoices.handle((year, task) -> {
                archive.at(year).push(task.identifier());
                return Decision.success();
            }),
            archive.handle((year, task) -> {
                archived.add(year + ":" + task.identifier());
                return Decision.success();
            })
        )) {
            tester.assertActiveKeys(invoices, Year.of(2025));
            tester.assertActiveKeys(archive, Year.of(2025));

            invoices.activate(Year.of(2026));
            archive.activate(Year.of(2026));
            tester.assertActiveKeys(invoices, Year.of(2025), Year.of(2026));
            assertThatThrownBy(() -> tester.assertActiveKeys(invoices, Year.of(2025)))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("v2-invoices");

            invoices.at(Year.of(2025)).push("inv-25", "amt-100");
            invoices.at(Year.of(2026)).push("inv-26", "amt-200");
            tester.assertPushed(invoices, Year.of(2025), 1);
            assertThat(tester.pushedPayloads(invoices, Year.of(2026))).containsExactly("amt-200");

            tester.drainAll(invoices);
            tester.assertSucceeded(invoices, Year.of(2025), "inv-25");
            tester.assertSucceeded(invoices, Year.of(2026), "inv-26");

            tester.assertPushed(archive, Year.of(2025), 1);
            tester.assertPushed(archive, Year.of(2026), 1);
            tester.drainAll(archive);
            tester.assertSucceeded(archive, Year.of(2025), "inv-25");
            tester.assertSucceeded(archive, Year.of(2026), "inv-26");
            assertThat(archived).containsExactlyInAnyOrder("2025:inv-25", "2026:inv-26");
        }
    }

    @Test
    void supportsFaultInjectionAndDeadLetterAssertionsOnV2Handles() {
        Varde varde = ext.varde();
        VardeTester tester = ext.tester();
        KeyTopic jobs = varde.keyTopic("v2-jobs", TopicOptions.builder()
            .concurrency(1)
            .retryPolicy(RetryPolicy.none())
            .pollInterval(Duration.ofMillis(20))
            .build());

        try (VardeBinding _ = jobs.handle(id -> Decision.success())) {
            tester.failNext(jobs, 1, new IllegalStateException("injected-v2-boom"));
            assertThat(tester.pendingInjectedFailures(jobs)).isEqualTo(1);
            jobs.push("job-fail");

            tester.drain(jobs);
            tester.assertDeadLettered(jobs, "job-fail", err -> err.contains("injected-v2-boom"));
            assertThat(tester.pendingInjectedFailures(jobs)).isZero();
        }
    }
}
