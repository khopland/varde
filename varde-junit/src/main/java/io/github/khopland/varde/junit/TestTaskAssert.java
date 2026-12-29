package io.github.khopland.varde.junit;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.TopicRef;

import org.assertj.core.api.AbstractAssert;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.ListAssert;
import org.jspecify.annotations.Nullable;

/**
 * Fluent AssertJ assertions for a unit-test {@link TestTask}.
 *
 * @param <T> payload type
 */
public final class TestTaskAssert<T> extends AbstractAssert<TestTaskAssert<T>, TestTask<T>> {

    TestTaskAssert(@Nullable TestTask<T> actual) {
        super(actual, TestTaskAssert.class);
    }

    private TestTask<T> task() {
        isNotNull();
        return Objects.requireNonNull(actual);
    }

    /** Asserts that a push with {@code identifier} was staged on {@code targetTopic}. */
    public <C> TestTaskAssert<T> stagedPush(TopicRef<C> targetTopic, String identifier) {
        return stagedPush(Objects.requireNonNull(targetTopic, "targetTopic").name(), identifier);
    }

    /** Asserts that a push with {@code identifier} and {@code expectedPayload} was staged on {@code targetTopic}. */
    public <C> TestTaskAssert<T> stagedPush(
        TopicRef<C> targetTopic,
        String identifier,
        @Nullable C expectedPayload
    ) {
        Objects.requireNonNull(targetTopic, "targetTopic");
        Objects.requireNonNull(identifier, "identifier");
        List<TaskDraft<C>> drafts = task().stagedPushes(targetTopic);
        boolean matched = drafts.stream()
            .anyMatch(d -> identifier.equals(d.identifier()) && Objects.equals(expectedPayload, d.payload()));
        if (!matched) {
            failWithMessage("Expected %s to stage a push to '%s' with identifier='%s' and payload=%s, but staged pushes were %s",
                task(), targetTopic.name(), identifier, expectedPayload, describePushes(task().stagedPushes()));
        }
        return this;
    }

    /** Asserts that a push with {@code identifier} was staged on {@code targetTopicName}. */
    public TestTaskAssert<T> stagedPush(String targetTopicName, String identifier) {
        Objects.requireNonNull(targetTopicName, "targetTopicName");
        Objects.requireNonNull(identifier, "identifier");
        List<TaskDraft<?>> drafts = task().stagedPushes(targetTopicName);
        boolean matched = drafts.stream().anyMatch(d -> identifier.equals(d.identifier()));
        if (!matched) {
            failWithMessage("Expected %s to stage a push to '%s' with identifier='%s', but staged pushes were %s",
                task(), targetTopicName, identifier, describePushes(task().stagedPushes()));
        }
        return this;
    }

    /** Returns an AssertJ {@link ListAssert} over staged pushes targeting {@code targetTopic}. */
    public <C> ListAssert<TaskDraft<C>> stagedPushes(TopicRef<C> targetTopic) {
        return Assertions.assertThat(task().stagedPushes(targetTopic));
    }

    /** Returns an AssertJ {@link ListAssert} over staged pushes targeting {@code targetTopicName}. */
    public ListAssert<TaskDraft<?>> stagedPushes(String targetTopicName) {
        return Assertions.assertThat(task().stagedPushes(targetTopicName));
    }

    /** Asserts that no downstream pushes were staged on any topic. */
    public TestTaskAssert<T> stagedNoPushes() {
        List<TaskDraft<?>> all = task().stagedPushes();
        if (!all.isEmpty()) {
            failWithMessage("Expected %s to stage no pushes, but staged %d: %s",
                task(), all.size(), describePushes(all));
        }
        return this;
    }

    /** Asserts that no downstream pushes were staged on {@code targetTopic}. */
    public TestTaskAssert<T> stagedNoPushes(TopicRef<?> targetTopic) {
        String topicName = Objects.requireNonNull(targetTopic, "targetTopic").name();
        List<TaskDraft<?>> matching = task().stagedPushes(topicName);
        if (!matching.isEmpty()) {
            failWithMessage("Expected %s to stage no pushes to '%s', but staged %d: %s",
                task(), topicName, matching.size(), describePushes(matching));
        }
        return this;
    }

    /** Asserts that exactly {@code expectedCount} commit hooks were registered. */
    public TestTaskAssert<T> registeredCommitHooks(int expectedCount) {
        int actualCount = task().commitHooks().size();
        if (actualCount != expectedCount) {
            failWithMessage("Expected %s to register %d commit hook(s), but registered %d",
                task(), expectedCount, actualCount);
        }
        return this;
    }

    /** Asserts that no commit hooks were registered. */
    public TestTaskAssert<T> registeredNoCommitHooks() {
        return registeredCommitHooks(0);
    }

    /** Asserts that {@link TestTask#savedCursor()} equals {@code expectedCursor}. */
    public TestTaskAssert<T> savedCursor(String expectedCursor) {
        Objects.requireNonNull(expectedCursor, "expectedCursor");
        String actualCursor = task().savedCursor();
        if (!expectedCursor.equals(actualCursor)) {
            failWithMessage("Expected %s to have savedCursor='%s', but was '%s'",
                task(), expectedCursor, actualCursor);
        }
        return this;
    }

    /** Asserts that no cursor was saved. */
    public TestTaskAssert<T> hasNoSavedCursor() {
        String actualCursor = task().savedCursor();
        if (actualCursor != null) {
            failWithMessage("Expected %s to have no saved cursor, but was '%s'", task(), actualCursor);
        }
        return this;
    }

    /** Asserts that the handler finished the task with {@link TestTask#complete()}. */
    public TestTaskAssert<T> isCompleted() {
        if (!task().isCompleted()) {
            failWithMessage("Expected the handler to call complete() on %s", task());
        }
        return this;
    }

    /** Asserts that progress was reported with {@code expectedPercent}. */
    public TestTaskAssert<T> reportedProgress(int expectedPercent) {
        TaskProgress progress = task().progress();
        if (progress == null || progress.percent() != expectedPercent) {
            failWithMessage("Expected %s to report progress %d%%, but was %s", task(), expectedPercent, progress);
        }
        return this;
    }

    /** Asserts that progress was reported with {@code expectedPercent} and {@code expectedDetail}. */
    public TestTaskAssert<T> reportedProgress(int expectedPercent, @Nullable String expectedDetail) {
        TaskProgress progress = task().progress();
        if (progress == null || progress.percent() != expectedPercent || !Objects.equals(expectedDetail, progress.detail())) {
            failWithMessage("Expected %s to report progress (%d%%, detail='%s'), but was %s",
                task(), expectedPercent, expectedDetail, progress);
        }
        return this;
    }

    /** Asserts that {@link TestTask#outcomeStep()} equals {@code expectedStep}. */
    public TestTaskAssert<T> recordedOutcomeStep(String expectedStep) {
        Objects.requireNonNull(expectedStep, "expectedStep");
        String actualStep = task().outcomeStep();
        if (!expectedStep.equals(actualStep)) {
            failWithMessage("Expected %s to record outcomeStep='%s', but was '%s'",
                task(), expectedStep, actualStep);
        }
        return this;
    }

    /** Asserts that the task's current deadline is strictly after {@code instant}. */
    public TestTaskAssert<T> deadlineAfter(Instant instant) {
        Objects.requireNonNull(instant, "instant");
        Instant actualDeadline = task().deadline();
        if (!actualDeadline.isAfter(instant)) {
            failWithMessage("Expected %s deadline to be after %s, but was %s",
                task(), instant, actualDeadline);
        }
        return this;
    }

    private static List<String> describePushes(List<TaskDraft<?>> drafts) {
        return drafts.stream()
            .map(d -> d.topicName() + "/" + d.identifier() + "(" + d.payload() + ")")
            .toList();
    }
}
