package io.github.khopland.varde.engine;

import io.github.khopland.varde.engine.Committer.Turn;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;

/**
 * Bounds concurrent shared round trips for a topic and coalesces slots that arrive while all round-trip slots are busy
 * into the next round trip.
 */
final class RoundTripGate<T> {

    @FunctionalInterface
    interface Executor<T> {
        Turn run(List<ActiveTaskHandle<T>> done, int limit);
    }

    /** What a slot wants committed and claimed. It gets a null turn when it must do that itself. */
    private record Request<T>(List<ActiveTaskHandle<T>> done, int limit, CompletableFuture<@Nullable Turn> turn) {}

    private final int maxRoundTrips;
    private final ReentrantLock lock = new ReentrantLock();
    // Guarded by lock
    private int roundTrips;
    private final ArrayDeque<Request<T>> waiting = new ArrayDeque<>();

    RoundTripGate(int maxRoundTrips) {
        this.maxRoundTrips = maxRoundTrips;
    }

    boolean isBusy() {
        lock.lock();
        try {
            return roundTrips > 0 || !waiting.isEmpty();
        } finally {
            lock.unlock();
        }
    }

    int inFlightRoundTrips() {
        lock.lock();
        try {
            return roundTrips;
        } finally {
            lock.unlock();
        }
    }

    int waitingCount() {
        lock.lock();
        try {
            return waiting.size();
        } finally {
            lock.unlock();
        }
    }

    Turn turn(List<ActiveTaskHandle<T>> done, int limit, Executor<T> executor) {
        Request<T> mine = new Request<>(done, limit, new CompletableFuture<>());
        lock.lock();
        try {
            if (roundTrips < maxRoundTrips) {
                roundTrips++;
                mine.turn.complete(null);
            } else {
                waiting.add(mine);
            }
        } finally {
            lock.unlock();
        }
        try {
            Turn turn = mine.turn.join();
            return turn != null ? turn : share(mine, executor);
        } catch (CompletionException e) {
            throw e.getCause() instanceof RuntimeException cause ? cause : e;
        }
    }

    /** Makes a round trip for one slot and for all that wait now, then leaves the next one to the first that waits by then. */
    private Turn share(Request<T> mine, Executor<T> executor) {
        List<Request<T>> requests = new ArrayList<>(List.of(mine));
        lock.lock();
        try {
            requests.addAll(waiting);
            waiting.clear();
        } finally {
            lock.unlock();
        }
        List<Request<T>> others = requests.subList(1, requests.size());
        try {
            Turn all = executor.run(requests.stream().flatMap(r -> r.done.stream()).toList(),
                requests.stream().mapToInt(Request::limit).sum());
            int from = Math.min(mine.limit, all.claimed().size());
            Turn first = new Turn(all.claimed().subList(0, from), all.drained(), all.passed());
            for (Request<T> request : others) {
                int to = Math.min(from + request.limit, all.claimed().size());
                request.turn.complete(new Turn(all.claimed().subList(from, to), all.drained(), all.passed()));
                from = to;
            }
            return first;
        } catch (Throwable t) {
            others.forEach(request -> request.turn.completeExceptionally(t));
            throw t;
        } finally {
            lock.lock();
            try {
                Request<T> next = waiting.poll();
                if (next != null) {
                    next.turn.complete(null);
                } else {
                    roundTrips--;
                }
            } finally {
                lock.unlock();
            }
        }
    }
}
