package io.github.khopland.varde.junit;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.DeadLetterTask;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicQueueSnapshot;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;

import org.assertj.core.api.AbstractAssert;
import org.jspecify.annotations.Nullable;

/**
 * Fluent AssertJ assertions over a {@link Varde} instance or {@link VardeTester}.
 */
public final class VardeAssert extends AbstractAssert<VardeAssert, VardeAdmin> {

    private final @Nullable Varde varde;
    private final @Nullable VardeTester tester;

    VardeAssert(@Nullable VardeAdmin admin, @Nullable Varde varde, @Nullable VardeTester tester) {
        super(admin, VardeAssert.class);
        this.varde = varde;
        this.tester = tester;
    }

    private VardeAdmin admin() {
        isNotNull();
        return Objects.requireNonNull(actual);
    }

    private VardeTester requireTester(String assertionName) {
        if (tester == null) {
            throw new IllegalStateException(
                assertionName + " requires a VardeTester; pass VardeTester or VardeExtension to VardeAssertions.assertThat(...)");
        }
        return tester;
    }

    /** Scopes assertions to {@code topic}. */
    public <T> TopicAssert<T> topic(TopicRef<T> topic) {
        Objects.requireNonNull(topic, "topic");
        return new TopicAssert<>(topic.name(), admin(), tester, this);
    }

    /** Scopes assertions to the bound {@code topic}. */
    public <T> TopicAssert<T> topic(Topic<T> topic) {
        Objects.requireNonNull(topic, "topic");
        return new TopicAssert<>(topic.name(), admin(), tester, this);
    }

    /** Scopes assertions to the named topic. */
    public TopicAssert<Object> topic(String topicName) {
        Objects.requireNonNull(topicName, "topicName");
        return new TopicAssert<>(topicName, admin(), tester, this);
    }

    /** Shortcut for {@code topic(topic).task(identifier)}. */
    public TaskAssert task(TopicRef<?> topic, String identifier) {
        return topic(topic).task(identifier);
    }

    /** Shortcut for {@code topic(topic).task(identifier)}. */
    public TaskAssert task(Topic<?> topic, String identifier) {
        return topic(topic).task(identifier);
    }

    /** Shortcut for {@code topic(topicName).task(identifier)}. */
    public TaskAssert task(String topicName, String identifier) {
        return topic(topicName).task(identifier);
    }

    /** Fetches batch {@code batchId} and returns a {@link BatchAssert} for it. */
    public BatchAssert batch(long batchId) {
        VardeAdmin a = admin();
        Optional<BatchInfo> found = a.batches().get(batchId);
        if (found.isEmpty()) {
            failWithMessage("Expected batch #%d to exist, but none was found.%s",
                batchId, VardeDiagnostics.format(a, tester, null, null));
        }
        return new BatchAssert(found.orElseThrow(), this);
    }

    /** Fetches the active batch holding {@code key} and returns a {@link BatchAssert} for it. */
    public BatchAssert batchByKey(String key) {
        Objects.requireNonNull(key, "key");
        VardeAdmin a = admin();
        Optional<BatchInfo> found = a.batches().findByKey(key);
        if (found.isEmpty()) {
            failWithMessage("Expected an active batch with key '%s', but none was found.%s",
                key, VardeDiagnostics.format(a, tester, null, null));
        }
        return new BatchAssert(found.orElseThrow(), this);
    }

    /** Asserts that no topic has any dead-lettered tasks. */
    public VardeAssert hasNoDeadLetters() {
        VardeAdmin a = admin();
        List<String> found = new ArrayList<>();
        for (TopicQueueSnapshot snap : a.cluster().queueSnapshots()) {
            if (snap.deadLetter() > 0) {
                for (DeadLetterTask d : a.topic(snap.topic()).deadLetters(10)) {
                    found.add(snap.topic() + "/" + d.identifier() + " (" + VardeDiagnostics.truncate(d.lastError()) + ")");
                }
            }
        }
        if (!found.isEmpty()) {
            failWithMessage("Expected no dead letters across any topic, but found %d: %s%s",
                found.size(), found, VardeDiagnostics.format(a, tester, null, null));
        }
        return this;
    }

    /** Asserts that no topic has any ready tasks. */
    public VardeAssert hasNoReadyTasks() {
        VardeAdmin a = admin();
        long ready = a.cluster().queueSnapshots().stream().mapToLong(TopicQueueSnapshot::ready).sum();
        if (ready > 0) {
            failWithMessage("Expected no ready tasks across any topic, but found %d.%s",
                ready, VardeDiagnostics.format(a, tester, null, null));
        }
        return this;
    }

    /** Asserts that no topic has any active tasks. */
    public VardeAssert hasNoActiveTasks() {
        VardeAdmin a = admin();
        long active = a.cluster().queueSnapshots().stream().mapToLong(TopicQueueSnapshot::active).sum();
        if (active > 0) {
            failWithMessage("Expected no active tasks across any topic, but found %d.%s",
                active, VardeDiagnostics.format(a, tester, null, null));
        }
        return this;
    }

    /** Asserts that no topic has any ready or active tasks. */
    public VardeAssert isIdle() {
        VardeAdmin a = admin();
        List<TopicQueueSnapshot> snapshots = a.cluster().queueSnapshots();
        long ready = snapshots.stream().mapToLong(TopicQueueSnapshot::ready).sum();
        long active = snapshots.stream().mapToLong(TopicQueueSnapshot::active).sum();
        if (ready > 0 || active > 0) {
            failWithMessage("Expected Varde to be idle (ready=0, active=0), but found ready=%d, active=%d.%s",
                ready, active, VardeDiagnostics.format(a, tester, null, null));
        }
        return this;
    }

    /** Asserts that the engine reports {@link Varde#isHealthy()} as {@code true}. */
    public VardeAssert isHealthy() {
        VardeAdmin a = admin();
        if (varde == null) {
            throw new IllegalStateException("isHealthy() requires a Varde engine");
        }
        if (!varde.isHealthy()) {
            failWithMessage("Expected Varde engine to be healthy, but isHealthy() was false.%s",
                VardeDiagnostics.format(a, tester, null, null));
        }
        return this;
    }

    /** Asserts that the engine reports {@link VardeHealth.Status#DEGRADED}. */
    public VardeAssert isDegraded() {
        VardeAdmin a = admin();
        if (varde == null) {
            throw new IllegalStateException("isDegraded() requires a Varde engine");
        }
        VardeHealth.Status status = varde.health().status();
        if (status != VardeHealth.Status.DEGRADED) {
            failWithMessage("Expected Varde engine to be DEGRADED, but status was %s.%s",
                status, VardeDiagnostics.format(a, tester, null, null));
        }
        return this;
    }

    /** Asserts that the engine reports {@link VardeHealth.Status#DOWN}. */
    public VardeAssert isDown() {
        VardeAdmin a = admin();
        if (varde == null) {
            throw new IllegalStateException("isDown() requires a Varde engine");
        }
        VardeHealth.Status status = varde.health().status();
        if (status != VardeHealth.Status.DOWN) {
            failWithMessage("Expected Varde engine to be DOWN, but status was %s.%s",
                status, VardeDiagnostics.format(a, tester, null, null));
        }
        return this;
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted {@code topic}. */
    public VardeAssert hasPushed(TopicRef<?> topic, int expectedCount) {
        return hasPushed(Objects.requireNonNull(topic, "topic").name(), expectedCount);
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted {@code topic}. */
    public VardeAssert hasPushed(Topic<?> topic, int expectedCount) {
        return hasPushed(Objects.requireNonNull(topic, "topic").name(), expectedCount);
    }

    /** Asserts that exactly {@code expectedCount} committed pushes targeted {@code topicName}. */
    public VardeAssert hasPushed(String topicName, int expectedCount) {
        VardeTester t = requireTester("hasPushed");
        Objects.requireNonNull(topicName, "topicName");
        List<String> idents = t.pushedIdentifiers(topicName);
        if (idents.size() != expectedCount) {
            failWithMessage("Expected %d committed push(es) to topic '%s', but got %d (identifiers=%s).%s",
                expectedCount, topicName, idents.size(), idents, VardeDiagnostics.format(admin(), t, topicName, null));
        }
        return this;
    }

    /** Asserts that no committed pushes targeted {@code topic}. */
    public VardeAssert hasNothingPushed(TopicRef<?> topic) {
        return hasPushed(topic, 0);
    }

    /** Asserts that no committed pushes targeted {@code topic}. */
    public VardeAssert hasNothingPushed(Topic<?> topic) {
        return hasPushed(topic, 0);
    }

    /** Asserts that no committed pushes targeted {@code topicName}. */
    public VardeAssert hasNothingPushed(String topicName) {
        return hasPushed(topicName, 0);
    }
}
