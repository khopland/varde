package io.github.khopland.varde.feed;

import java.lang.invoke.MethodHandles;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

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
        if (connection != null) {
            logs.appendOn(connection, feed, key, event);
        } else if (task != null) {
            logs.stage(task, feed, key, event);
        } else {
            logs.append(feed, key, event);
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
