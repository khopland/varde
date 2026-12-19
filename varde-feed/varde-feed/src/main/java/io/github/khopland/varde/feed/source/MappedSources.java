package io.github.khopland.varde.feed.source;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/** Capability-preserving wrappers for {@link CursorSource#map} and {@link AckSource#map}. */
final class MappedSources {

    private MappedSources() {}

    @SuppressWarnings("unchecked")
    static <E, T, C> CursorSource<T, C> mapCursor(
        CursorSource<E, C> delegate,
        Function<? super E, ? extends T> mapper,
        @Nullable Function<? super T, ? extends C> cursorOf
    ) {
        Objects.requireNonNull(delegate, "delegate");
        Objects.requireNonNull(mapper, "mapper");
        List<Class<?>> interfaces = new ArrayList<>(5);
        interfaces.add(CursorSource.class);
        if (delegate instanceof ReverseCursorSource<?, ?>) {
            interfaces.add(ReverseCursorSource.class);
        } else if (delegate instanceof SeeksToLatest<?>) {
            interfaces.add(SeeksToLatest.class);
        }
        if (delegate instanceof TimeSeekable<?>) {
            interfaces.add(TimeSeekable.class);
        }
        if (delegate instanceof Lag<?>) {
            interfaces.add(Lag.class);
        }
        if (cursorOf != null && delegate instanceof Bounded<?, ?>) {
            interfaces.add(Bounded.class);
        }
        return (CursorSource<T, C>) Proxy.newProxyInstance(
            CursorSource.class.getClassLoader(),
            interfaces.toArray(Class<?>[]::new),
            (proxy, method, args) -> invokeCursor(delegate, mapper, cursorOf, proxy, method, args)
        );
    }

    @SuppressWarnings({"unchecked", "ReferenceEquality"})
    private static <E, T, C> @Nullable Object invokeCursor(
        CursorSource<E, C> delegate,
        Function<? super E, ? extends T> mapper,
        @Nullable Function<? super T, ? extends C> cursorOf,
        Object proxy,
        Method method,
        @Nullable Object @Nullable [] args
    ) throws Throwable {
        String name = method.getName();
        int paramCount = method.getParameterCount();
        if (name.equals("equals") && paramCount == 1) {
            return proxy == (args != null ? args[0] : null);
        }
        if (name.equals("hashCode") && paramCount == 0) {
            return System.identityHashCode(proxy);
        }
        if (name.equals("toString") && paramCount == 0) {
            return "MappedCursorSource[" + delegate + "]";
        }
        if (name.equals("read") && paramCount == 3 && args != null) {
            String partition = (String) Objects.requireNonNull(args[0], "partition");
            C cursor = (C) Objects.requireNonNull(args[1], "cursor");
            int max = (Integer) Objects.requireNonNull(args[2], "max");
            Page<E, C> page = delegate.read(partition, cursor, max);
            return mapPage(page, mapper);
        }
        if (name.equals("readBackward") && paramCount == 3 && args != null) {
            String partition = (String) Objects.requireNonNull(args[0], "partition");
            C cursor = (C) Objects.requireNonNull(args[1], "cursor");
            int max = (Integer) Objects.requireNonNull(args[2], "max");
            Page<E, C> page = ((ReverseCursorSource<E, C>) delegate).readBackward(partition, cursor, max);
            return mapPage(page, mapper);
        }
        if (name.equals("readBackward") && paramCount == 4 && args != null) {
            String partition = (String) Objects.requireNonNull(args[0], "partition");
            C cursor = (C) Objects.requireNonNull(args[1], "cursor");
            @Nullable C stopAfter = (C) args[2];
            int max = (Integer) Objects.requireNonNull(args[3], "max");
            Page<E, C> page = ((ReverseCursorSource<E, C>) delegate).readBackward(partition, cursor, stopAfter, max);
            return mapPage(page, mapper);
        }
        if (name.equals("after") && paramCount == 2 && args != null && cursorOf != null) {
            T entry = (T) Objects.requireNonNull(args[1], "entry");
            return Objects.requireNonNull(cursorOf.apply(entry), "mapped cursor");
        }
        if (name.equals("map") && paramCount == 1 && args != null) {
            Function<T, Object> fn = (Function<T, Object>) Objects.requireNonNull(args[0], "mapper");
            return mapCursor((CursorSource<T, C>) proxy, fn, null);
        }
        if (name.equals("map") && paramCount == 2 && args != null) {
            Function<T, Object> fn = (Function<T, Object>) Objects.requireNonNull(args[0], "mapper");
            Function<Object, C> cf = (Function<Object, C>) Objects.requireNonNull(args[1], "cursorOf");
            return mapCursor((CursorSource<T, C>) proxy, fn, cf);
        }
        try {
            return method.invoke(delegate, args);
        } catch (InvocationTargetException e) {
            throw e.getCause() != null ? e.getCause() : e;
        }
    }

    private static <E, T, C> Page<T, C> mapPage(Page<E, C> page, Function<? super E, ? extends T> mapper) {
        if (page.isEmpty()) {
            return Page.of(List.of(), page.next(), page.more());
        }
        List<E> sourceEntries = page.entries();
        List<T> mapped = new ArrayList<>(sourceEntries.size());
        for (E entry : sourceEntries) {
            mapped.add(Objects.requireNonNull(mapper.apply(entry), "mapped entry"));
        }
        return Page.of(mapped, page.next(), page.more());
    }

    static <E, T, R> AckSource<T, R> mapAck(AckSource<E, R> delegate, Function<? super E, ? extends T> mapper) {
        Objects.requireNonNull(delegate, "delegate");
        Objects.requireNonNull(mapper, "mapper");
        return new AckSource<>() {
            @Override
            public String description() {
                return delegate.description();
            }

            @Override
            public List<String> partitions() throws Exception {
                return delegate.partitions();
            }

            @Override
            public void open() throws Exception {
                delegate.open();
            }

            @Override
            public void close() throws Exception {
                delegate.close();
            }

            @Override
            public List<Delivery<T, R>> receive(String lane, int max) throws Exception {
                List<Delivery<E, R>> raw = delegate.receive(lane, max);
                if (raw.isEmpty()) {
                    return List.of();
                }
                List<Delivery<T, R>> out = new ArrayList<>(raw.size());
                for (Delivery<E, R> d : raw) {
                    Exception failure = d.failure();
                    if (failure != null) {
                        out.add(Delivery.undecodable(d.receipt(), failure));
                        continue;
                    }
                    try {
                        T mapped = Objects.requireNonNull(mapper.apply(d.entry()), "mapped entry");
                        out.add(Delivery.of(mapped, d.receipt()));
                    } catch (Exception e) {
                        out.add(Delivery.undecodable(d.receipt(), e));
                    }
                }
                return out;
            }

            @Override
            public void ack(String lane, List<R> receipts) throws Exception {
                delegate.ack(lane, receipts);
            }

            @Override
            public void nack(String lane, List<R> receipts) throws Exception {
                delegate.nack(lane, receipts);
            }

            @Override
            public void reject(String lane, List<R> receipts) throws Exception {
                delegate.reject(lane, receipts);
            }

            @Override
            public String toString() {
                return "MappedAckSource[" + delegate + "]";
            }
        };
    }
}
