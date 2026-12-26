package io.github.khopland.varde.junit;

import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.SpecResolver;

import org.assertj.core.api.AbstractAssert;
import org.jspecify.annotations.Nullable;

/**
 * Fluent AssertJ assertions over a task lineage tree returned by {@link TaskAssert#lineage()}.
 */
public final class LineageAssert extends AbstractAssert<LineageAssert, List<VardeAdmin.TaskSummary>> {

    private final VardeAdmin admin;
    private final @Nullable VardeTester tester;
    private final TaskAssert parentTask;
    private final @Nullable VardeAssert parentVarde;

    LineageAssert(
        List<VardeAdmin.TaskSummary> lineage,
        VardeAdmin admin,
        @Nullable VardeTester tester,
        TaskAssert parentTask,
        @Nullable VardeAssert parentVarde
    ) {
        super(lineage, LineageAssert.class);
        this.admin = admin;
        this.tester = tester;
        this.parentTask = parentTask;
        this.parentVarde = parentVarde;
    }

    private List<VardeAdmin.TaskSummary> tree() {
        isNotNull();
        return Objects.requireNonNull(actual);
    }

    private String diagnostics() {
        List<VardeAdmin.TaskSummary> nodes = tree();
        VardeAdmin.TaskSummary focus = nodes.isEmpty() ? null : nodes.getFirst();
        return VardeDiagnostics.format(admin, tester, focus == null ? null : focus.topic(), focus);
    }

    public LineageAssert hasSize(int expectedSize) {
        List<VardeAdmin.TaskSummary> nodes = tree();
        if (nodes.size() != expectedSize) {
            failWithMessage("Expected lineage to contain %d task(s), but contained %d.%s",
                expectedSize, nodes.size(), diagnostics());
        }
        return this;
    }

    public LineageAssert allSucceeded() {
        List<VardeAdmin.TaskSummary> nodes = tree();
        if (nodes.isEmpty()) {
            failWithMessage("Expected non-empty lineage with all tasks succeeded, but lineage was empty.%s", diagnostics());
        }
        List<String> notSucceeded = nodes.stream()
            .filter(t -> !"succeeded".equals(t.state()))
            .map(t -> t.topic() + "/" + t.identifier() + " [" + t.state() + "]")
            .toList();
        if (!notSucceeded.isEmpty()) {
            failWithMessage("Expected all %d task(s) in lineage to succeed, but found non-succeeded: %s.%s",
                nodes.size(), notSucceeded, diagnostics());
        }
        return this;
    }

    public LineageAssert hasNoDeadLetters() {
        List<VardeAdmin.TaskSummary> nodes = tree();
        List<String> dead = nodes.stream()
            .filter(t -> "dead_letter".equals(t.state()))
            .map(t -> t.topic() + "/" + t.identifier() + " (" + VardeDiagnostics.truncate(t.lastError()) + ")")
            .toList();
        if (!dead.isEmpty()) {
            failWithMessage("Expected no dead letters in lineage, but found: %s.%s", dead, diagnostics());
        }
        return this;
    }

    /** Asserts that the lineage's topics (in task-id order) match the given topic specs. */
    @SafeVarargs
    public final LineageAssert containsTopics(Class<? extends TopicSpec<?>>... expectedTopics) {
        Objects.requireNonNull(expectedTopics, "expectedTopics");
        String[] names = new String[expectedTopics.length];
        for (int i = 0; i < expectedTopics.length; i++) {
            names[i] = SpecResolver.topicName(Objects.requireNonNull(expectedTopics[i], "expectedTopics[" + i + "]"));
        }
        return containsTopicNames(names);
    }

    /** Asserts that the lineage's topic names (in task-id order) match {@code expectedTopicNames}. */
    public LineageAssert containsTopicNames(String... expectedTopicNames) {
        Objects.requireNonNull(expectedTopicNames, "expectedTopicNames");
        List<String> actualTopics = tree().stream().map(VardeAdmin.TaskSummary::topic).toList();
        List<String> expected = List.of(expectedTopicNames);
        if (!actualTopics.equals(expected)) {
            failWithMessage("Expected lineage topics to be %s, but were %s.%s",
                expected, actualTopics, diagnostics());
        }
        return this;
    }

    /** Returns to the {@link TaskAssert} this lineage was navigated from. */
    public TaskAssert andTask() {
        return parentTask;
    }

    /** Returns to the root {@link VardeAssert}. */
    public VardeAssert and() {
        if (parentVarde != null) {
            return parentVarde;
        }
        return new VardeAssert(admin, null, tester);
    }
}
