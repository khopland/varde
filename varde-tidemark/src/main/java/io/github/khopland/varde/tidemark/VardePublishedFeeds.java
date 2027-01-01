package io.github.khopland.varde.tidemark;

import java.util.Objects;

import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.PublishedFeeds;
import io.github.khopland.tidemark.publish.TransactionBinding;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.Varde;

import org.jspecify.annotations.Nullable;

/**
 * Helpers for appending to Tidemark {@link PublishedFeed}s atomically with Varde task completion.
 *
 * <p>Requires {@code io.github.khopland.tidemark:tidemark-publish} on the classpath. Configure
 * {@link PublishedFeeds.Builder#transactions(TransactionBinding)} with
 * {@link #transactionBinding(Varde)} (or {@link #transactionBinding(Varde, TransactionBinding)}
 * when composing with Spring's {@code @Transactional}) so that {@code orderEvents.append(...)}
 * inside any Varde task handler automatically stages onto {@link Task#onCommit} and wakes Tidemark
 * readers only once the completion transaction commits.
 *
 * <p>For {@link io.github.khopland.varde.BatchTopicHandler}s or worker threads without an active
 * {@link TopicScope}, bind a specific task explicitly with {@link #onCommit(Task, PublishedFeed)}
 * or {@link #forTask(Task)}.
 */
public final class VardePublishedFeeds {

    private VardePublishedFeeds() {}

    /**
     * Returns a {@link TransactionBinding} that stages {@link PublishedFeed} appends onto the
     * active {@link TopicScope} task whenever one is bound (regardless of which {@link Varde}
     * instance owns it). Outside a task scope, appends commit immediately.
     */
    public static TransactionBinding transactionBinding() {
        return new TopicScopeTransactionBinding(null, TransactionBinding.NONE);
    }

    /**
     * Returns a {@link TransactionBinding} that stages {@link PublishedFeed} appends onto the
     * active {@link TopicScope} task when it belongs to {@code varde} (or has no bound owner, as
     * in unit tests using {@code TopicScope.run(testTask, ...)}). Tasks belonging to a different
     * {@link Varde} instance are ignored.
     */
    public static TransactionBinding transactionBinding(Varde varde) {
        return transactionBinding(varde, TransactionBinding.NONE);
    }

    /**
     * Returns a {@link TransactionBinding} that first tries {@code delegate} (for example,
     * Tidemark's {@code SpringTransactionBinding} for {@code @Transactional} methods, including
     * handlers calling {@link Task#complete()} or {@code VardeCommitTransaction.bind(...)}), and
     * otherwise stages onto the active {@link TopicScope} task belonging to {@code varde}.
     */
    public static TransactionBinding transactionBinding(Varde varde, TransactionBinding delegate) {
        Objects.requireNonNull(varde, "varde");
        Objects.requireNonNull(delegate, "delegate");
        return new TopicScopeTransactionBinding(varde, delegate);
    }

    /**
     * Returns a {@link TransactionBinding} that stages appends onto {@code task}'s
     * {@link Task#onCommit} hook and wakes Tidemark readers only once that transaction commits.
     */
    public static TransactionBinding forTask(Task<?> task) {
        Objects.requireNonNull(task, "task");
        return work -> {
            stageOnTask(task, work);
            return true;
        };
    }

    /**
     * Returns a view of {@code feed} whose appends commit atomically with {@code task} via
     * {@link Task#onCommit}, waking Tidemark readers only after commit.
     */
    public static <E> PublishedFeed<E> onCommit(Task<?> task, PublishedFeed<E> feed) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(feed, "feed");
        return feed.in(forTask(task));
    }

    private static void stageOnTask(Task<?> task, TransactionBinding.Work work) {
        String refusal = TopicScope.stagingRefusal();
        if (refusal != null) {
            throw new IllegalStateException(
                "Cannot stage a PublishedFeed append onto task " + task.id() + " " + refusal
                    + "; use feed.on(conn).append(...) instead");
        }
        task.onCommit(conn -> {
            work.run(conn);
            if (!TopicScope.afterCompletion(committed -> {
                if (committed) {
                    work.wakeReaders(true);
                }
            })) {
                work.wakeReaders(false);
            }
        });
    }

    private static final class TopicScopeTransactionBinding implements TransactionBinding {
        private final @Nullable Varde owner;
        private final TransactionBinding delegate;

        TopicScopeTransactionBinding(@Nullable Varde owner, TransactionBinding delegate) {
            this.owner = owner;
            this.delegate = delegate;
        }

        @Override
        public boolean join(Work work) throws java.sql.SQLException {
            if (delegate.join(work)) {
                return true;
            }
            Task<?> task = currentTask();
            if (task == null) {
                return false;
            }
            stageOnTask(task, work);
            return true;
        }

        @SuppressWarnings("ReferenceEquality") // Intentional Varde engine-instance identity check
        private @Nullable Task<?> currentTask() {
            Task<?> task = TopicScope.current();
            if (task == null) {
                return null;
            }
            if (owner != null) {
                Varde currentOwner = TopicScope.currentOwner();
                if (currentOwner != null && currentOwner != owner) {
                    return null;
                }
            }
            return task;
        }
    }
}
