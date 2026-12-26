package io.github.khopland.varde.junit;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Predicate;

import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.SpecResolver;

import org.assertj.core.api.AbstractAssert;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.ListAssert;
import org.jspecify.annotations.Nullable;

/**
 * Fluent AssertJ assertions for a single task looked up via {@link VardeAssert} or {@link TopicAssert}.
 */
public final class TaskAssert extends AbstractAssert<TaskAssert, VardeAdmin.TaskSummary> {

    private final VardeAdmin admin;
    private final @Nullable VardeTester tester;
    private final @Nullable TopicAssert<?> parentTopic;
    private final @Nullable VardeAssert parentVarde;

    TaskAssert(
        VardeAdmin.TaskSummary task,
        VardeAdmin admin,
        @Nullable VardeTester tester,
        @Nullable TopicAssert<?> parentTopic,
        @Nullable VardeAssert parentVarde
    ) {
        super(task, TaskAssert.class);
        this.admin = admin;
        this.tester = tester;
        this.parentTopic = parentTopic;
        this.parentVarde = parentVarde;
    }

    private VardeAdmin.TaskSummary task() {
        isNotNull();
        return Objects.requireNonNull(actual);
    }

    private String diagnostics() {
        VardeAdmin.TaskSummary t = task();
        return VardeDiagnostics.format(admin, tester, t.topic(), t);
    }

    // ---- state assertions ----

    public TaskAssert succeeded() {
        return hasState("succeeded");
    }

    public TaskAssert succeededWithDetail(String expectedDetail) {
        Objects.requireNonNull(expectedDetail, "expectedDetail");
        succeeded();
        VardeAdmin.TaskSummary t = task();
        if (!expectedDetail.equals(t.detail())) {
            failWithMessage("Expected task '%s' on topic '%s' to succeed with detail '%s', but detail was '%s'.%s",
                t.identifier(), t.topic(), expectedDetail, t.detail(), diagnostics());
        }
        return this;
    }

    public TaskAssert deadLettered() {
        return hasState("dead_letter");
    }

    public TaskAssert filtered() {
        return hasState("filtered");
    }

    public TaskAssert filteredWithReason(String expectedReason) {
        Objects.requireNonNull(expectedReason, "expectedReason");
        filtered();
        return hasDetail(expectedReason, "filtered");
    }

    public TaskAssert suspended() {
        return hasState("suspended");
    }

    public TaskAssert suspendedWithReason(String expectedReason) {
        Objects.requireNonNull(expectedReason, "expectedReason");
        suspended();
        return hasDetail(expectedReason, "suspended");
    }

    public TaskAssert cancelled() {
        return hasState("cancelled");
    }

    public TaskAssert expired() {
        return hasState("expired");
    }

    public TaskAssert discarded() {
        return hasState("discarded");
    }

    public TaskAssert discardedWithReason(String expectedReason) {
        Objects.requireNonNull(expectedReason, "expectedReason");
        discarded();
        VardeAdmin.TaskSummary t = task();
        if (!expectedReason.equals(t.discardReason())) {
            failWithMessage("Expected task '%s' on topic '%s' to be discarded with reason '%s', but discardReason was '%s'.%s",
                t.identifier(), t.topic(), expectedReason, t.discardReason(), diagnostics());
        }
        return this;
    }

    public TaskAssert isReady() {
        return hasState("ready");
    }

    public TaskAssert isActive() {
        return hasState("active");
    }

    public TaskAssert isScheduled() {
        return hasState("scheduled");
    }

    private TaskAssert hasState(String expectedState) {
        VardeAdmin.TaskSummary t = task();
        if (!expectedState.equals(t.state())) {
            String errorPart = t.lastError() != null ? "\n  lastError: " + VardeDiagnostics.truncate(t.lastError()) : "";
            failWithMessage("Expected task '%s' on topic '%s' to be <%s>\n  but was <%s> (claims=%d, failures=%d)%s%s",
                t.identifier(), t.topic(), expectedState, t.state(), t.claims(), t.failures(), errorPart, diagnostics());
        }
        return this;
    }

    private TaskAssert hasDetail(String expectedReason, String stateLabel) {
        VardeAdmin.TaskSummary t = task();
        if (!expectedReason.equals(t.lastError())) {
            failWithMessage("Expected task '%s' on topic '%s' to be %s with reason '%s', but reason was '%s'.%s",
                t.identifier(), t.topic(), stateLabel, expectedReason, t.lastError(), diagnostics());
        }
        return this;
    }

    // ---- error & attempt assertions ----

    /** Asserts that the task's {@code lastError} references the given exception type. */
    public TaskAssert withError(Class<? extends Throwable> exceptionType) {
        Objects.requireNonNull(exceptionType, "exceptionType");
        VardeAdmin.TaskSummary t = task();
        if (!matchesExceptionType(t.lastError(), exceptionType)) {
            failWithMessage("Expected task '%s' on topic '%s' to have error of type <%s>, but lastError was <%s>.%s",
                t.identifier(), t.topic(), exceptionType.getName(), t.lastError(), diagnostics());
        }
        return this;
    }

    /** Asserts that the task's {@code lastError} references {@code exceptionType} and contains {@code messageSubstring}. */
    public TaskAssert withError(Class<? extends Throwable> exceptionType, String messageSubstring) {
        Objects.requireNonNull(messageSubstring, "messageSubstring");
        withError(exceptionType);
        return withErrorContaining(messageSubstring);
    }

    /** Asserts that the task's {@code lastError} contains {@code substring}. */
    public TaskAssert withErrorContaining(String substring) {
        Objects.requireNonNull(substring, "substring");
        VardeAdmin.TaskSummary t = task();
        String err = t.lastError();
        if (err == null || !err.contains(substring)) {
            failWithMessage("Expected task '%s' on topic '%s' to have error containing <%s>, but lastError was <%s>.%s",
                t.identifier(), t.topic(), substring, err, diagnostics());
        }
        return this;
    }

    /** Asserts that the task's {@code lastError} is non-null and matches {@code predicate}. */
    public TaskAssert withErrorMatching(Predicate<String> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        VardeAdmin.TaskSummary t = task();
        String err = t.lastError();
        if (err == null || !predicate.test(err)) {
            failWithMessage("Expected task '%s' on topic '%s' to have error matching predicate, but lastError was <%s>.%s",
                t.identifier(), t.topic(), err, diagnostics());
        }
        return this;
    }

    static boolean matchesExceptionType(@Nullable String error, Class<? extends Throwable> exceptionType) {
        if (error == null) {
            return false;
        }
        return error.contains(exceptionType.getName()) || error.startsWith(exceptionType.getSimpleName() + ":")
            || error.equals(exceptionType.getSimpleName());
    }

    public TaskAssert withFailures(int expectedFailures) {
        VardeAdmin.TaskSummary t = task();
        if (t.failures() != expectedFailures) {
            failWithMessage("Expected task '%s' on topic '%s' to have %d failure(s), but had %d.%s",
                t.identifier(), t.topic(), expectedFailures, t.failures(), diagnostics());
        }
        return this;
    }

    public TaskAssert withNoFailures() {
        return withFailures(0);
    }

    public TaskAssert withClaims(int expectedClaims) {
        VardeAdmin.TaskSummary t = task();
        if (t.claims() != expectedClaims) {
            failWithMessage("Expected task '%s' on topic '%s' to have %d claim(s), but had %d.%s",
                t.identifier(), t.topic(), expectedClaims, t.claims(), diagnostics());
        }
        return this;
    }

    /** Runs custom AssertJ checks against the task's recorded {@link VardeAdmin.AttemptError}s (newest first). */
    public TaskAssert withAttemptErrors(Consumer<ListAssert<VardeAdmin.AttemptError>> checks) {
        Objects.requireNonNull(checks, "checks");
        checks.accept(Assertions.assertThat(admin.attemptErrors(task().taskId())));
        return this;
    }

    // ---- headers ----

    public TaskAssert withHeader(String key, String expectedValue) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(expectedValue, "expectedValue");
        VardeAdmin.TaskSummary t = task();
        String actualValue = t.headers().get(key);
        if (!expectedValue.equals(actualValue)) {
            failWithMessage("Expected task '%s' on topic '%s' to have header '%s'='%s', but was '%s' (headers=%s).%s",
                t.identifier(), t.topic(), key, expectedValue, actualValue, t.headers(), diagnostics());
        }
        return this;
    }

    public TaskAssert withHeaders(Map<String, String> expectedHeaders) {
        Objects.requireNonNull(expectedHeaders, "expectedHeaders");
        VardeAdmin.TaskSummary t = task();
        for (Map.Entry<String, String> entry : expectedHeaders.entrySet()) {
            String actualValue = t.headers().get(entry.getKey());
            if (!entry.getValue().equals(actualValue)) {
                failWithMessage("Expected task '%s' on topic '%s' to contain headers %s, but actual headers were %s.%s",
                    t.identifier(), t.topic(), expectedHeaders, t.headers(), diagnostics());
            }
        }
        return this;
    }

    // ---- lineage & downstream pushes ----

    /** Asserts that this task directly pushed at least one child task to {@code downstreamTopic}. */
    public TaskAssert andPushed(Class<? extends TopicSpec<?>> downstreamTopic) {
        return andPushed(SpecResolver.topicName(Objects.requireNonNull(downstreamTopic, "downstreamTopic")));
    }

    /** Asserts that this task directly pushed child tasks to {@code downstreamTopic} with the exact identifiers (in id order). */
    public TaskAssert andPushed(Class<? extends TopicSpec<?>> downstreamTopic, String... childIdentifiers) {
        return andPushed(SpecResolver.topicName(Objects.requireNonNull(downstreamTopic, "downstreamTopic")), childIdentifiers);
    }

    /** Asserts that this task directly pushed at least one child task to {@code downstreamTopic}. */
    public TaskAssert andPushed(Topic<?> downstreamTopic) {
        return andPushed(Objects.requireNonNull(downstreamTopic, "downstreamTopic").name());
    }

    /** Asserts that this task directly pushed child tasks to {@code downstreamTopic} with the exact identifiers (in id order). */
    public TaskAssert andPushed(Topic<?> downstreamTopic, String... childIdentifiers) {
        return andPushed(Objects.requireNonNull(downstreamTopic, "downstreamTopic").name(), childIdentifiers);
    }

    /** Asserts that this task directly pushed at least one child task to {@code downstreamTopicName}. */
    public TaskAssert andPushed(String downstreamTopicName) {
        Objects.requireNonNull(downstreamTopicName, "downstreamTopicName");
        VardeAdmin.TaskSummary t = task();
        List<VardeAdmin.TaskSummary> children = directChildrenOn(t, downstreamTopicName);
        if (children.isEmpty()) {
            failWithMessage("Expected task '%s' (#%d) on topic '%s' to push at least one child to '%s', but none was pushed.%s",
                t.identifier(), t.taskId(), t.topic(), downstreamTopicName, diagnostics());
        }
        return this;
    }

    /** Asserts that this task directly pushed child tasks to {@code downstreamTopicName} with the exact identifiers (in id order). */
    public TaskAssert andPushed(String downstreamTopicName, String... childIdentifiers) {
        Objects.requireNonNull(downstreamTopicName, "downstreamTopicName");
        Objects.requireNonNull(childIdentifiers, "childIdentifiers");
        VardeAdmin.TaskSummary t = task();
        List<String> actualIdents = directChildrenOn(t, downstreamTopicName).stream()
            .map(VardeAdmin.TaskSummary::identifier)
            .toList();
        List<String> expected = List.of(childIdentifiers);
        if (!actualIdents.equals(expected)) {
            failWithMessage("Expected task '%s' (#%d) on topic '%s' to push children %s to '%s', but pushed %s.%s",
                t.identifier(), t.taskId(), t.topic(), expected, downstreamTopicName, actualIdents, diagnostics());
        }
        return this;
    }

    /** Asserts that this task did not directly push any child tasks. */
    public TaskAssert andPushedNothing() {
        VardeAdmin.TaskSummary t = task();
        List<VardeAdmin.TaskSummary> children = directChildren(t);
        if (!children.isEmpty()) {
            List<String> desc = children.stream().map(c -> c.topic() + "/" + c.identifier()).toList();
            failWithMessage("Expected task '%s' (#%d) on topic '%s' not to push any child tasks, but pushed %s.%s",
                t.identifier(), t.taskId(), t.topic(), desc, diagnostics());
        }
        return this;
    }

    /** Returns a {@link LineageAssert} over the full lineage tree containing this task. */
    public LineageAssert lineage() {
        VardeAdmin.TaskSummary t = task();
        List<VardeAdmin.TaskSummary> tree = admin.lineage(t.taskId());
        return new LineageAssert(tree, admin, tester, this, parentVarde);
    }

    private List<VardeAdmin.TaskSummary> directChildren(VardeAdmin.TaskSummary parent) {
        long parentId = parent.taskId();
        return admin.lineage(parentId).stream()
            .filter(node -> Long.valueOf(parentId).equals(node.parentId()))
            .toList();
    }

    private List<VardeAdmin.TaskSummary> directChildrenOn(VardeAdmin.TaskSummary parent, String downstreamTopic) {
        long parentId = parent.taskId();
        return admin.lineage(parentId).stream()
            .filter(node -> Long.valueOf(parentId).equals(node.parentId()) && node.topic().equals(downstreamTopic))
            .toList();
    }

    // ---- navigation ----

    /** Returns to the parent {@link TopicAssert} to assert on another task on the same topic. */
    public TopicAssert<?> andTopic() {
        if (parentTopic != null) {
            return parentTopic;
        }
        return new TopicAssert<>(task().topic(), admin, tester, parentVarde);
    }

    /** Returns to the root {@link VardeAssert} to assert on other topics or cluster state. */
    public VardeAssert and() {
        if (parentVarde != null) {
            return parentVarde;
        }
        return new VardeAssert(admin, null, tester);
    }
}
