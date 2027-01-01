package io.github.khopland.varde.tidemark;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.TransactionalSink;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.Varde;

import org.jspecify.annotations.Nullable;

/**
 * Tidemark {@link TransactionalSink} that delivers Varde signals ({@link Varde#signal}) atomically
 * inside the feed page's commit transaction and wakes waiting tasks only after commit.
 *
 * <p>Works with both {@link FeedSpec#to(io.github.khopland.tidemark.FeedSink)} and published-feed
 * relays ({@code FeedPublication.to(name, sink)}). Extraction runs before any connection is
 * requested; pages where all events have {@code null} or blank identifiers skip acquiring a
 * connection.
 *
 * @param <E> event payload type
 */
public final class VardeSignalSink<E> implements TransactionalSink<E> {

    private record SignalDelivery<S>(String identifier, @Nullable S value) {}

    private final Varde varde;
    private final SignalRef<Object> signal;
    private final Function<? super FeedEvent<E>, ? extends @Nullable String> identifier;
    private final Function<? super FeedEvent<E>, ? extends @Nullable Object> value;

    @SuppressWarnings("unchecked")
    private <S> VardeSignalSink(
        Varde varde,
        SignalRef<S> signal,
        Function<? super FeedEvent<E>, ? extends @Nullable String> identifier,
        Function<? super FeedEvent<E>, ? extends @Nullable S> value
    ) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.signal = (SignalRef<Object>) Objects.requireNonNull(signal, "signal");
        this.identifier = Objects.requireNonNull(identifier, "identifier");
        this.value = Objects.requireNonNull(value, "value");
    }

    /**
     * Delivers {@code signal} using {@link FeedEvent#key()} as the task identifier and
     * {@link FeedEvent#value()} as the signal value. Events with a {@code null} or blank key are
     * skipped.
     */
    public static <S> VardeSignalSink<S> of(Varde varde, SignalRef<S> signal) {
        return new VardeSignalSink<>(varde, signal, FeedEvent::key, FeedEvent::value);
    }

    /**
     * Delivers a value-less {@code signal} using the identifier extracted from each event. Events
     * whose extracted identifier is {@code null} or blank are skipped.
     */
    public static <E> VardeSignalSink<E> of(
        Varde varde,
        SignalRef<Void> signal,
        Function<? super FeedEvent<E>, ? extends @Nullable String> identifier
    ) {
        return new VardeSignalSink<>(varde, signal, identifier, _ -> null);
    }

    /**
     * Delivers {@code signal} using the identifier and value extracted from each event. Events
     * whose extracted identifier is {@code null} or blank are skipped.
     */
    public static <E, S> VardeSignalSink<E> of(
        Varde varde,
        SignalRef<S> signal,
        Function<? super FeedEvent<E>, ? extends @Nullable String> identifier,
        Function<? super FeedEvent<E>, ? extends @Nullable S> value
    ) {
        return new VardeSignalSink<>(varde, signal, identifier, value);
    }

    @Override
    public void send(List<FeedEvent<E>> events, FeedContext ctx) {
        Objects.requireNonNull(events, "events");
        Objects.requireNonNull(ctx, "ctx");
        if (events.isEmpty()) {
            return;
        }
        List<SignalDelivery<Object>> deliveries = new ArrayList<>(events.size());
        for (FeedEvent<E> event : events) {
            String id = identifier.apply(event);
            if (id == null || id.isBlank()) {
                continue;
            }
            deliveries.add(new SignalDelivery<>(id, value.apply(event)));
        }
        if (deliveries.isEmpty()) {
            return;
        }
        Varde.Pusher pusher = varde.on(ctx.connection());
        for (SignalDelivery<Object> delivery : deliveries) {
            pusher.signal(signal, delivery.identifier(), delivery.value());
        }
        ctx.afterCommit(pusher::afterCommit);
    }
}
