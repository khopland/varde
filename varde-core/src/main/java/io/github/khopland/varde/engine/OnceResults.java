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

    // guarded by this
    private final Map<String, String> results;
    private final Set<String> running = new HashSet<>();

    OnceResults(@Nullable String stored) {
        this.results = new LinkedHashMap<>(HeadersJson.decode(stored));
    }

    /** {@code systemMeta} for others to see: the results may be secret, and are of no use to them. */
    static Map<String, String> hide(Map<String, String> systemMeta) {
        if (!systemMeta.containsKey(KEY)) {
            return systemMeta;
        }
        Map<String, String> rest = new LinkedHashMap<>(systemMeta);
        rest.remove(KEY);
        return rest;
    }

    /** Returns what the step gave, or null if the caller is to run it and then call {@link #end}. */
    synchronized @Nullable String begin(String step) {
        String result = results.get(step);
        if (result == null) {
            if (results.size() + running.size() >= MAX_STEPS) {
                throw new IllegalStateException("A task can have " + MAX_STEPS + " steps with task.once, and '" + step
                    + "' is one more. Use varde-workflow for work with many steps");
            }
            if (!running.add(step)) {
                throw new IllegalStateException("The step '" + step + "' runs already, on another thread or around this one");
            }
        }
        return result;
    }

    synchronized void end(String step) {
        running.remove(step);
    }

    /** All results, with one more, as they are stored. */
    synchronized String with(String step, String result) {
        String json = HeadersJson.with(HeadersJson.encode(results), step, result);
        if (json.length() > MAX_LENGTH) {
            throw new IllegalStateException("The step '" + step + "' has run, but its result can't be saved: the results of a task's"
                + " steps with task.once may take " + MAX_LENGTH + " characters, and would take " + json.length()
                + ". Return less, such as an id");
        }
        return json;
    }

    synchronized void put(String step, String result) {
        results.put(step, result);
    }

    /** The transaction that saved it rolled back. */
    synchronized void remove(String step) {
        results.remove(step);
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
            String contentType = stored.substring(0, space);
            VersionedCodec.checkUnversioned(codec, contentType);
            return codec.decode(Base64.getDecoder().decode(stored.substring(space + 1)), contentType);
        } catch (RuntimeException e) {
            throw new VardeException("The step '" + step + "' ran in an earlier attempt, but its result can't be read. "
                + "If its type has changed, give the step another name: it then runs again", e);
        }
    }
}
