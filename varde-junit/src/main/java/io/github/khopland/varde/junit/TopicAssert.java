package io.github.khopland.varde.junit;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.VardeAdmin;

import org.assertj.core.api.AbstractAssert;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.ListAssert;
import org.jspecify.annotations.Nullable;

/**
 * Fluent AssertJ assertions scoped to a single Varde topic.
 *
 * @param <T> payload type of the topic (or {@link Object} when addressed by topic name)
 */
public final class TopicAssert<T> extends AbstractAssert<TopicAssert<T>, String> {

    private final @Nullable VardeAdmin admin;
    private final @Nullable VardeTester tester;
    private final @Nullable VardeAssert parent;

    TopicAssert(
        @Nullable String topicName,
        @Nullable VardeAdmin admin,
        @Nullable VardeTester tester,
        @Nullable VardeAssert parent
    ) {
        super(topicName, TopicAssert.class);
        this.admin = admin;
        this.tester = tester;
        this.parent = parent;
    }

    private String topicName() {
        isNotNull();
        return Objects.requireNonNull(actual);
    }

    private VardeAdmin admin() {
        isNotNull();
        return Objects.requireNonNull(admin);
    }

    private VardeTester requireTester(String assertionName) {
        if (tester == null) {
            throw new IllegalStateException(
                assertionName + " requires a VardeTester; pass VardeTester or VardeExtension to VardeAssertions.assertThat(...)");
        }
        return tester;
    }

    /** Looks up the latest task with {@code identifier} on this topic and returns a {@link TaskAssert}. */
    public TaskAssert task(String identifier) {
        Objects.requireNonNull(identifier, "identifier");
        String topic = topicName();
        VardeAdmin a = admin();
        Optional<VardeAdmin.TaskSummary> found = findTask(a, topic, identifier);
        if (found.isEmpty()) {
            failWithMessage("Expected task '%s' to exist on topic '%s', but none was found.%s",
                identifier, topic, VardeDiagnostics.format(a, tester, topic, null));
        }
        return new TaskAssert(found.orElseThrow(), a, tester, this, parent);
    }

    /** Asserts that no task with {@code identifier} exists on this topic (queued, dead-lettered, or retained outcome). */
    public TopicAssert<T> hasNoTask(String identifier) {
        Objects.requireNonNull(identifier, "identifier");
        String topic = topicName();
        VardeAdmin a = admin();
        Optional<VardeAdmin.TaskSummary> found = findTask(a, topic, identifier);
        if (found.isPresent()) {
            VardeAdmin.TaskSummary task = found.get();
            failWithMessage("Expected no task '%s' on topic '%s', but found #%d in state <%s>.%s",
                identifier, topic, task.taskId(), task.state(), VardeDiagnostics.format(a, tester, topic, task));
        }
        return this;
    }

    private static Optional<VardeAdmin.TaskSummary> findTask(VardeAdmin admin, String topicName, String identifier) {
        for (VardeAdmin.TaskSummary t : admin.searchByIdentifier(identifier, 1_000)) {
            if (t.topic().equals(topicName)) {
                return Optional.of(t);
            }
        }
        return Optional.empty();
    }

    // ---- queue depth ----

    public TopicAssert<T> hasReady(long expected) {
        VardeAdmin.TopicStats stats = admin().topic(topicName()).stats();
        if (stats.ready() != expected) {
            failWithMessage("Expected topic '%s' to have %d ready task(s), but had %d (%s).%s",
                topicName(), expected, stats.ready(), stats, VardeDiagnostics.format(admin(), tester, topicName(), null));
        }
        return this;
    }

    public TopicAssert<T> hasNoReady() {
        return hasReady(0);
    }

    public TopicAssert<T> hasActive(long expected) {
        VardeAdmin.TopicStats stats = admin().topic(topicName()).stats();
        if (stats.active() != expected) {
            failWithMessage("Expected topic '%s' to have %d active task(s), but had %d (%s).%s",
                topicName(), expected, stats.active(), stats, VardeDiagnostics.format(admin(), tester, topicName(), null));
        }
        return this;
    }

    public TopicAssert<T> hasNoActive() {
        return hasActive(0);
    }

    public TopicAssert<T> hasScheduled(long expected) {
        VardeAdmin.TopicStats stats = admin().topic(topicName()).stats();
        if (stats.scheduled() != expected) {
            failWithMessage("Expected topic '%s' to have %d scheduled task(s), but had %d (%s).%s",
                topicName(), expected, stats.scheduled(), stats, VardeDiagnostics.format(admin(), tester, topicName(), null));
        }
        return this;
    }

    public TopicAssert<T> hasNoScheduled() {
        return hasScheduled(0);
    }

    public TopicAssert<T> hasSuspended(long expected) {
        VardeAdmin.TopicStats stats = admin().topic(topicName()).stats();
        if (stats.suspended() != expected) {
            failWithMessage("Expected topic '%s' to have %d suspended task(s), but had %d (%s).%s",
                topicName(), expected, stats.suspended(), stats, VardeDiagnostics.format(admin(), tester, topicName(), null));
        }
        return this;
    }

    public TopicAssert<T> hasNoSuspended() {
        return hasSuspended(0);
    }

    public TopicAssert<T> hasDeadLetters(long expected) {
        VardeAdmin.TopicStats stats = admin().topic(topicName()).stats();
        if (stats.deadLetter() != expected) {
            failWithMessage("Expected topic '%s' to have %d dead letter(s), but had %d (%s).%s",
                topicName(), expected, stats.deadLetter(), stats, VardeDiagnostics.format(admin(), tester, topicName(), null));
        }
        return this;
    }

    public TopicAssert<T> hasNoDeadLetters() {
        return hasDeadLetters(0);
    }

    /** Asserts that ready, active, scheduled, suspended, and dead-letter counts are all 0. */
    public TopicAssert<T> isEmpty() {
        VardeAdmin.TopicStats stats = admin().topic(topicName()).stats();
        if (stats.ready() != 0 || stats.active() != 0 || stats.scheduled() != 0
            || stats.suspended() != 0 || stats.deadLetter() != 0) {
            failWithMessage("Expected topic '%s' to be empty, but stats were %s.%s",
                topicName(), stats, VardeDiagnostics.format(admin(), tester, topicName(), null));
        }
        return this;
    }

    // ---- pause state ----

    public TopicAssert<T> isPaused() {
        VardeAdmin.TopicInfo info = findTopicInfo();
        if (info == null || !info.paused()) {
            failWithMessage("Expected topic '%s' to be paused, but it was not paused.%s",
                topicName(), VardeDiagnostics.format(admin(), tester, topicName(), null));
        }
        return this;
    }

    public TopicAssert<T> isNotPaused() {
        VardeAdmin.TopicInfo info = findTopicInfo();
        if (info != null && info.paused()) {
            failWithMessage("Expected topic '%s' not to be paused, but it was paused (reason=%s, by=%s).%s",
                topicName(), info.pausedReason(), info.pausedBy(), VardeDiagnostics.format(admin(), tester, topicName(), null));
        }
        return this;
    }

    public TopicAssert<T> isPausedWithReason(String expectedReason) {
        Objects.requireNonNull(expectedReason, "expectedReason");
        VardeAdmin.TopicInfo info = findTopicInfo();
        if (info == null || !info.paused()) {
            failWithMessage("Expected topic '%s' to be paused with reason '%s', but it was not paused.%s",
                topicName(), expectedReason, VardeDiagnostics.format(admin(), tester, topicName(), null));
        } else if (!expectedReason.equals(info.pausedReason())) {
            failWithMessage("Expected topic '%s' to be paused with reason '%s', but reason was '%s'.%s",
                topicName(), expectedReason, info.pausedReason(), VardeDiagnostics.format(admin(), tester, topicName(), null));
        }
        return this;
    }

    private VardeAdmin.@Nullable TopicInfo findTopicInfo() {
        String topic = topicName();
        for (VardeAdmin.TopicInfo info : admin().cluster().topics()) {
            if (info.name().equals(topic)) {
                return info;
            }
        }
        return null;
    }

    // ---- captured pushes (requires VardeTester) ----

    /** Asserts that exactly {@code expectedCount} committed pushes targeted this topic. */
    public TopicAssert<T> wasPushed(int expectedCount) {
        VardeTester t = requireTester("wasPushed");
        List<String> idents = t.pushedIdentifiers(topicName());
        if (idents.size() != expectedCount) {
            failWithMessage("Expected %d committed push(es) to topic '%s', but got %d (identifiers=%s).%s",
                expectedCount, topicName(), idents.size(), idents, VardeDiagnostics.format(admin(), t, topicName(), null));
        }
        return this;
    }

    /** Asserts that no committed pushes targeted this topic. */
    public TopicAssert<T> wasNotPushed() {
        return wasPushed(0);
    }

    /** Asserts that committed pushes to this topic had exactly these identifiers, in commit order. */
    public TopicAssert<T> wasPushedWithIdentifiers(String... expectedIdentifiers) {
        Objects.requireNonNull(expectedIdentifiers, "expectedIdentifiers");
        VardeTester t = requireTester("wasPushedWithIdentifiers");
        List<String> actualIdents = t.pushedIdentifiers(topicName());
        List<String> expected = List.of(expectedIdentifiers);
        if (!actualIdents.equals(expected)) {
            failWithMessage("Expected committed pushes to topic '%s' with identifiers %s, but got %s.%s",
                topicName(), expected, actualIdents, VardeDiagnostics.format(admin(), t, topicName(), null));
        }
        return this;
    }

    /** Returns an AssertJ {@link ListAssert} over the payloads pushed to this topic, in commit order. */
    @SuppressWarnings("unchecked")
    public ListAssert<@Nullable T> pushedPayloads() {
        VardeTester t = requireTester("pushedPayloads");
        List<TaskDraft<?>> drafts = t.pushed(topicName());
        List<@Nullable T> payloads = new ArrayList<>(drafts.size());
        for (TaskDraft<?> d : drafts) {
            payloads.add((T) d.payload());
        }
        return Assertions.assertThat(payloads);
    }

    /** Returns an AssertJ {@link ListAssert} over the {@link TaskDraft}s pushed to this topic, in commit order. */
    @SuppressWarnings("unchecked")
    public ListAssert<TaskDraft<T>> pushedDrafts() {
        VardeTester t = requireTester("pushedDrafts");
        List<TaskDraft<?>> drafts = t.pushed(topicName());
        List<TaskDraft<T>> typed = new ArrayList<>(drafts.size());
        for (TaskDraft<?> d : drafts) {
            typed.add((TaskDraft<T>) d);
        }
        return Assertions.assertThat(typed);
    }

    // ---- navigation ----

    /** Returns to the parent {@link VardeAssert} to chain assertions on other topics or cluster state. */
    public VardeAssert and() {
        if (parent != null) {
            return parent;
        }
        return new VardeAssert(admin(), null, tester);
    }
}
