package io.github.khopland.varde.feed.source;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/** What {@link CursorSource#map} and {@link AckSource#map} return. */
final class MappedSources {

    private MappedSources() {}

    /** Declares every capability, and {@linkplain #supports supports} those the source it maps does. */
    @SuppressWarnings("unchecked")
    record Cursors<E, T, C>(
        CursorSource<E, C> source,
        Function<? super E, ? extends T> mapper,
        @Nullable Function<? super T, ? extends C> cursorOf
    ) implements ReverseCursorSource<T, C>, Bounded<T, C>, TimeSeekable<C>, Lag<C> {

        @Override
        public boolean supports(Class<?> capability) {
            return source.supports(capability) && (capability != Bounded.class || cursorOf != null);
        }

        @Override
        public String description() {
            return source.description();
        }

        @Override
        public List<String> partitions() throws Exception {
            return source.partitions();
        }

        @Override
        public void open() throws Exception {
            source.open();
        }

        @Override
        public void close() throws Exception {
            source.close();
        }

        @Override
        public CursorCodec<C> cursors() {
            return source.cursors();
        }

        @Override
        public C beginning(String partition) throws Exception {
            return source.beginning(partition);
        }

        @Override
        public Page<T, C> read(String partition, C cursor, int max) throws Exception {
            return map(source.read(partition, cursor, max));
        }

        @Override
        public Page<T, C> readBackward(String partition, C cursor, @Nullable C stopAfter, int max) throws Exception {
            return map(((ReverseCursorSource<E, C>) source).readBackward(partition, cursor, stopAfter, max));
        }

        private Page<T, C> map(Page<E, C> page) {
            return new Page<>(page.entries().stream().<T>map(mapper).toList(), page.next(), page.more());
        }

        @Override
        public C latest(String partition) throws Exception {
            return ((SeeksToLatest<C>) source).latest(partition);
        }

        @Override
        public C at(String partition, Instant time) throws Exception {
            return ((TimeSeekable<C>) source).at(partition, time);
        }

        @Override
        public long behind(String partition, C cursor) throws Exception {
            return ((Lag<C>) source).behind(partition, cursor);
        }

        @Override
        public C after(String partition, T entry) {
            return Objects.requireNonNull(cursorOf, "cursorOf").apply(entry);
        }

        @Override
        public int compare(String partition, C left, C right) {
            return ((Bounded<E, C>) source).compare(partition, left, right);
        }
    }

    record Acks<E, T, R>(AckSource<E, R> source, Function<? super E, ? extends T> mapper) implements AckSource<T, R> {

        @Override
        public String description() {
            return source.description();
        }

        @Override
        public List<String> partitions() throws Exception {
            return source.partitions();
        }

        @Override
        public void open() throws Exception {
            source.open();
        }

        @Override
        public void close() throws Exception {
            source.close();
        }

        @Override
        public List<Delivery<T, R>> receive(String lane, int max) throws Exception {
            return source.receive(lane, max).stream().map(delivery -> delivery.<T>map(mapper)).toList();
        }

        @Override
        public void ack(String lane, List<R> receipts) throws Exception {
            source.ack(lane, receipts);
        }

        @Override
        public void nack(String lane, List<R> receipts) throws Exception {
            source.nack(lane, receipts);
        }

        @Override
        public void reject(String lane, List<R> receipts) throws Exception {
            source.reject(lane, receipts);
        }
    }
}
