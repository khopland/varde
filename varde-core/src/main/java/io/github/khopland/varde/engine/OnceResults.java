package io.github.khopland.varde.engine;

import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.VardeException;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/**
 * What the steps of {@code Task.once} gave, by their names. In {@code system_meta} they are one string, a JSON object with
 * {@code "<content type> <base64>"} for each step, or an empty string for null.
 */
final class OnceResults {

    /** In {@code system_meta}. */
    static final String KEY = "once";
    static final int MAX_STEPS = 32;
    static final int MAX_LENGTH = 64 * 1024;

    private static final String NULL = "";

    /** Identity token for an uncommitted step staged inside an open caller transaction. */
    static final class Pending {
        final String value;
        final Thread owner;

        Pending(String value, Thread owner) {
            this.value = value;
            this.owner = owner;
        }
    }

    // guarded by this
    private final Map<String, String> results;
    private final Map<String, Pending> pending = new LinkedHashMap<>();
    private final Map<String, String> inflight = new LinkedHashMap<>();
    private final Set<String> running = new HashSet<>();

    OnceResults(@Nullable String stored) {
        this.results = new LinkedHashMap<>(HeadersJson.decode(stored));
    }

    /** Returns what the step gave, or null if the caller is to run it and then call {@link #end}. */
    synchronized @Nullable String begin(String step) {
        String result = results.get(step);
        if (result == null) {
            Pending staged = pending.get(step);
            if (staged != null) {
                if (staged.owner == Thread.currentThread()) {
                    return staged.value;
                }
                throw new IllegalStateException("The step '" + step + "' runs already, on another thread or around this one");
            }
            if (results.size() + pending.size() + running.size() >= MAX_STEPS) {
                throw new IllegalStateException("A task can have " + MAX_STEPS + " steps with task.once, and '" + step
                    + "' is one more. Split longer work into follow-up tasks");
            }
            if (!running.add(step)) {
                throw new IllegalStateException("The step '" + step + "' runs already, on another thread or around this one");
            }
        }
        return result;
    }

    synchronized void end(String step) {
        running.remove(step);
        inflight.remove(step);
    }

    /**
     * Validates total size (including any uncommitted and concurrent in-flight saves), reserves {@code step}'s
     * encoded size while the save runs, and returns committed results plus {@code step}. Sending committed results
     * repairs any earlier step lost to failover while never leaking another thread's uncommitted step into Postgres.
     */
    synchronized String committedWith(String step, String result) {
        Map<String, String> combined = new LinkedHashMap<>(results);
        pending.forEach((k, v) -> combined.put(k, v.value));
        combined.putAll(inflight);
        String full = HeadersJson.with(HeadersJson.encode(combined), step, result);
        if (full.length() > MAX_LENGTH) {
            throw new IllegalStateException("The step '" + step + "' has run, but its result can't be saved: the results of a task's"
                + " steps with task.once may take " + MAX_LENGTH + " characters, and would take " + full.length()
                + ". Return less, such as an id");
        }
        inflight.put(step, result);
        return HeadersJson.with(HeadersJson.encode(results), step, result);
    }

    synchronized void put(String step, String result) {
        inflight.remove(step);
        pending.remove(step);
        results.put(step, result);
    }

    /** Stages a step saved inside an uncommitted caller transaction until that transaction finishes. */
    synchronized Pending putPending(String step, String result) {
        inflight.remove(step);
        Pending token = new Pending(result, Thread.currentThread());
        pending.put(step, token);
        return token;
    }

    /** Promotes or discards a step saved inside a caller transaction once that transaction completes. */
    synchronized void finishPending(String step, Pending token, boolean committed) {
        if (pending.get(step) == token) {
            pending.remove(step);
            if (committed) {
                results.put(step, token.value);
            }
        }
    }

    static <R> String encode(PayloadCodec<R> codec, @Nullable R result) {
        return result == null ? NULL : codec.contentType() + " " + Base64.getEncoder().encodeToString(codec.encode(result));
    }

    static <R> @Nullable R decode(String step, PayloadCodec<R> codec, String stored) {
        if (stored.equals(NULL)) {
            return null;
        }
        int space = stored.lastIndexOf(' ');
        try {
            return codec.decode(Base64.getDecoder().decode(stored.substring(space + 1)), stored.substring(0, space));
        } catch (RuntimeException e) {
            throw new VardeException("The step '" + step + "' ran in an earlier attempt, but its result can't be read. "
                + "If its type has changed, give the step another name: it then runs again", e);
        }
    }
}
