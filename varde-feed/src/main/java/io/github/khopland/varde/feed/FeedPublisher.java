package io.github.khopland.varde.feed;

import java.lang.invoke.MethodHandles;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

import io.github.khopland.varde.Task;

import org.jspecify.annotations.Nullable;

/**
 * Appends to one published feed: to {@code connection} or {@code task} if one is given, else to
 * whatever the caller is in.
 */
record FeedPublisher<E>(
    FeedLogs logs,
    Class<?> feed,
    @Nullable Connection connection,
    @Nullable Task<?> task
) implements PublishedFeed<E> {

    /** Implements {@code feed}, an interface that extends {@link PublishedFeed}. */
    @SuppressWarnings("ReferenceEquality")
    static <F extends PublishedFeed<?>> F implement(FeedLogs logs, Class<F> feed) {
        for (Method method : feed.getMethods()) {
            if (Modifier.isAbstract(method.getModifiers()) && method.getDeclaringClass() != PublishedFeed.class) {
                throw new IllegalArgumentException(feed.getName() + " can't be implemented: give " + method.getName()
                    + "(...) a body that calls append(...), or remove it");
            }
        }
        FeedPublisher<Object> publisher = new FeedPublisher<>(logs, feed, null, null);
        InvocationHandler handler = (proxy, method, args) -> {
            if (method.getDeclaringClass() == Object.class) {
                return switch (method.getName()) {
                    case "equals" -> args != null && proxy == args[0];
                    case "hashCode" -> System.identityHashCode(proxy);
                    default -> publisher.toString();
                };
            }
            if (method.getDeclaringClass() != PublishedFeed.class) {
                Class<?> declaring = method.getDeclaringClass();
                return MethodHandles.privateLookupIn(declaring, MethodHandles.lookup()) // it needn't be public
                    .unreflectSpecial(method, declaring).bindTo(proxy).invokeWithArguments(args == null ? List.of() : Arrays.asList(args));
            }
            try {
                return method.invoke(publisher, args);
            } catch (InvocationTargetException e) {
                throw Objects.requireNonNullElse(e.getCause(), e);
            }
        };
        return feed.cast(Proxy.newProxyInstance(feed.getClassLoader(), new Class<?>[] {feed}, handler));
    }

    @Override
    public void append(@Nullable String key, E event) {
        logs.append(connection, task, feed, Collections.singletonList(key), List.of(event));
    }

    @Override
    public void appendAll(Collection<? extends E> events, Function<? super E, ? extends @Nullable String> key) {
        if (!events.isEmpty()) {
            List<@Nullable String> keys = new ArrayList<>(events.size());
            events.forEach(event -> keys.add(key.apply(event)));
            logs.append(connection, task, feed, keys, List.copyOf(events));
        }
    }

    @Override
    public PublishedFeed<E> on(Connection connection) {
        return new FeedPublisher<>(logs, feed, Objects.requireNonNull(connection, "connection"), null);
    }

    @Override
    public PublishedFeed<E> from(Task<?> task) {
        return new FeedPublisher<>(logs, feed, null, Objects.requireNonNull(task, "task"));
    }

    @Override
    public String toString() {
        return "PublishedFeed[" + FeedPublication.resolveName(feed) + "]";
    }
}
