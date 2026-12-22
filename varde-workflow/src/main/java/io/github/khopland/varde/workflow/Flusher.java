package io.github.khopland.varde.workflow;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * Writes everything that waits at the same time in one round trip. The writes run on threads of their own: an interrupt
 * would close the connection of a virtual thread that waits for the database.
 */
final class Flusher<T, R extends @Nullable Object> {

    private static final int ROUND_TRIPS = 4;
    private static final int MOST = 100;

    private record Item<T, R extends @Nullable Object>(T value, CompletableFuture<R> result) {}

    private final boolean alone;
    private final Function<List<T>, List<R>> write;
    private final Deque<Item<T, R>> waiting = new ArrayDeque<>();
    private int running;

    /**
     * {@code write} returns one result for each value, or throws without having written anything. If it has to run on the
     * thread of the caller, whose transaction it works in, each value is written {@code alone}.
     */
    Flusher(boolean alone, Function<List<T>, List<R>> write) {
        this.alone = alone;
        this.write = write;
    }

    R write(T value) {
        if (alone) {
            return write.apply(List.of(value)).getFirst();
        }
        Item<T, R> item = new Item<>(value, new CompletableFuture<>());
        synchronized (this) {
            waiting.add(item);
            if (running < ROUND_TRIPS) {
                running++;
                Thread.ofVirtual().name("varde-workflow-flush").start(this::run);
            }
        }
        try {
            return item.result().join();
        } catch (CompletionException e) {
            throw e.getCause() instanceof RuntimeException cause ? cause : e;
        }
    }

    private void run() {
        for (List<Item<T, R>> items = next(); !items.isEmpty(); items = next()) {
            write(items);
        }
    }

    private synchronized List<Item<T, R>> next() {
        List<Item<T, R>> items = new ArrayList<>();
        while (items.size() < MOST && !waiting.isEmpty()) {
            items.add(waiting.remove());
        }
        if (items.isEmpty()) {
            running--;
        }
        return items;
    }

    private void write(List<Item<T, R>> items) {
        try {
            List<R> results = write.apply(items.stream().map(Item::value).toList());
            for (int i = 0; i < items.size(); i++) {
                items.get(i).result().complete(results.get(i));
            }
        } catch (Throwable t) {
            if (items.size() == 1) {
                items.getFirst().result().completeExceptionally(t);
            } else {
                items.forEach(item -> write(List.of(item))); // so that it fails only for the one that is to blame
            }
        }
    }
}
