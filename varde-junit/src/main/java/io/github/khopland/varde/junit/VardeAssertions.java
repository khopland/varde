package io.github.khopland.varde.junit;

import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import org.jspecify.annotations.Nullable;

/**
 * Entry point for fluent AssertJ assertions on Varde queues, topics, tasks, batches, {@link TestTask}s,
 * and {@link Decision}s.
 *
 * <pre>{@code
 * import static io.github.khopland.varde.junit.VardeAssertions.assertThat;
 *
 * assertThat(ext)
 *     .topic(OrdersHandler.class)
 *         .task("order-42")
 *             .succeeded()
 *             .andPushed(ShipmentsHandler.class, "order-42")
 *     .and()
 *     .hasNoDeadLetters();
 * }</pre>
 *
 * <p>Requires {@code org.assertj:assertj-core} on the test classpath.
 */
public final class VardeAssertions {

    private VardeAssertions() {}

    /** Creates an assertion scoped to a {@link Varde} instance. */
    public static VardeAssert assertThat(@Nullable Varde varde) {
        return varde == null
            ? new VardeAssert(null, null, null)
            : new VardeAssert(varde.admin(), varde, null);
    }

    /** Creates an assertion scoped to a {@link VardeTester}, including captured-push assertions. */
    public static VardeAssert assertThat(@Nullable VardeTester tester) {
        return tester == null
            ? new VardeAssert(null, null, null)
            : new VardeAssert(tester.admin(), tester.primaryEngine(), tester);
    }

    /** Creates an assertion scoped to a {@link VardeExtension}'s tester and engine. */
    public static VardeAssert assertThat(@Nullable VardeExtension extension) {
        return extension == null ? new VardeAssert(null, null, null) : assertThat(extension.tester());
    }

    /** Creates an assertion scoped to a bound {@link Topic}. */
    public static <T> TopicAssert<T> assertThat(@Nullable Topic<T> topic) {
        if (topic == null) {
            return new TopicAssert<>(null, null, null, null);
        }
        VardeAssert parent = assertThat(topic.varde());
        return new TopicAssert<>(topic.name(), topic.varde().admin(), null, parent);
    }

    /** Creates an assertion for a standalone {@link VardeAdmin.TaskSummary}. */
    public static TaskSummaryAssert assertThat(VardeAdmin.@Nullable TaskSummary task) {
        return new TaskSummaryAssert(task);
    }

    /** Creates an assertion for a {@link BatchInfo}. */
    public static BatchAssert assertThat(@Nullable BatchInfo batch) {
        return new BatchAssert(batch, null);
    }

    /** Creates an assertion for a {@link BatchSummary}. */
    public static BatchSummaryAssert assertThat(@Nullable BatchSummary summary) {
        return new BatchSummaryAssert(summary);
    }

    /** Creates an assertion for a unit-test {@link TestTask}. */
    public static <T> TestTaskAssert<T> assertThat(@Nullable TestTask<T> task) {
        return new TestTaskAssert<>(task);
    }

    /** Creates an assertion for a handler {@link Decision}. */
    public static DecisionAssert assertThat(@Nullable Decision decision) {
        return new DecisionAssert(decision);
    }
}
