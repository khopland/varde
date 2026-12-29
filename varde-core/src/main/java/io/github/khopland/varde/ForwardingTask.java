package io.github.khopland.varde;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.jspecify.annotations.Nullable;

/**
 * Base class for {@link Task} decorators that forwards every method to {@link #delegate()}.
 *
 * <p>Subclasses that transform the payload type (for example decrypting {@code Task<byte[]>} into
 * {@code Task<T>}) only need to override {@link #payload()} and any methods whose behavior they
 * customize; future methods added to {@link Task} are forwarded automatically.
 *
 * @param <T> exposed payload type
 */
public abstract class ForwardingTask<T> implements Task<T> {

    protected ForwardingTask() {}

    /** The underlying task to which all non-overridden calls are forwarded. */
    protected abstract Task<?> delegate();

    @Override
    public long id() {
        return delegate().id();
    }

    @Override
    public String topic() {
        return delegate().topic();
    }

    @Override
    public String identifier() {
        return delegate().identifier();
    }

    @Override
    public String idempotencyKey() {
        return delegate().idempotencyKey();
    }

    @Override
    public <C> Optional<C> findContext(Class<C> type) {
        return delegate().findContext(type);
    }

    @Override
    public @Nullable Long parentId() {
        return delegate().parentId();
    }

    @Override
    public @Nullable Long rootId() {
        return delegate().rootId();
    }

    @Override
    public @Nullable Long revivedFrom() {
        return delegate().revivedFrom();
    }

    @Override
    public @Nullable Long batchId() {
        return delegate().batchId();
    }

    @Override
    public @Nullable BatchSummary batchSummary() {
        return delegate().batchSummary();
    }

    @Override
    public @Nullable Instant scheduledFor() {
        return delegate().scheduledFor();
    }

    @Override
    public int claimToken() {
        return delegate().claimToken();
    }

    @Override
    public int failures() {
        return delegate().failures();
    }

    @Override
    @SuppressWarnings("unchecked")
    public @Nullable T payload() {
        return (T) delegate().payload();
    }

    @Override
    public Map<String, String> headers() {
        return delegate().headers();
    }

    @Override
    public Instant createdAt() {
        return delegate().createdAt();
    }

    @Override
    public boolean isCancelRequested() {
        return delegate().isCancelRequested();
    }

    @Override
    public boolean isShuttingDown() {
        return delegate().isShuttingDown();
    }

    @Override
    public @Nullable String cursor() {
        return delegate().cursor();
    }

    @Override
    public void saveCursor(String cursor) {
        delegate().saveCursor(cursor);
    }

    @Override
    public <R extends @Nullable Object, X extends Throwable> R once(
        String step, TypeRef<R> type, ScopedValue.CallableOp<? extends R, X> action
    ) throws X {
        return delegate().once(step, type, action);
    }

    @Override
    public <S> Signal<S> signal(SignalRef<S> signal) {
        return delegate().signal(signal);
    }

    @Override
    public void complete() {
        delegate().complete();
    }

    @Override
    public Instant deadline() {
        return delegate().deadline();
    }

    @Override
    public Instant extendDeadline(Duration atLeast) {
        return delegate().extendDeadline(atLeast);
    }

    @Override
    public void reportProgress(int percent, @Nullable String detail) {
        delegate().reportProgress(percent, detail);
    }

    @Override
    public @Nullable TaskProgress progress() {
        return delegate().progress();
    }

    @Override
    public void onCommit(CommitHook hook) {
        delegate().onCommit(hook);
    }

    @Override
    public <C> void push(TaskDraft<C> draft) {
        delegate().push(draft);
    }

    @Override
    public <C> void pushAll(List<TaskDraft<C>> drafts) {
        delegate().pushAll(drafts);
    }

    @Override
    public VardeObserver.Scope openScope() {
        return delegate().openScope();
    }

    @Override
    public VardeObserver.Scope openStepScope(String stepName) {
        return delegate().openStepScope(stepName);
    }

    @Override
    public void recordOutcomeStep(String stepName) {
        delegate().recordOutcomeStep(stepName);
    }
}
