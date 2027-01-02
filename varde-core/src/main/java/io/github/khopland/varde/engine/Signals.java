package io.github.khopland.varde.engine;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.Signal;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeException;
import java.util.Base64;
import java.util.concurrent.ThreadLocalRandom;
import org.jspecify.annotations.Nullable;

/**
 * The signals that a task has got, by their names. In {@code system_meta} they are one string, a JSON object with
 * {@code "<mark> <content type> <base64>"} for each, only the mark for one without a value, or an empty string if the task waited
 * for it in vain. The mark is new for each signal, so that a task that waits again can tell a new one from the one it has seen.
 */
final class Signals {

    /** In {@code system_meta}. */
    static final String KEY = "signals";
    /**
     * In {@code system_meta}: the mark of the signal that made the task ready, so that the attempt ran because of it, whether or
     * not the handler looks at it. With {@link #UNREAD} before it if the task was to wait for a signal that it had, but that its
     * handler had not looked at.
     */
    static final String WOKEN_BY = "woken_by";
    static final String UNREAD = "unread ";
    static final int MAX_BYTES = 48 * 1024;

    private static final String TIMED_OUT = "";

    private Signals() {}

    static <S> String encode(SignalRef<S> signal, @Nullable PayloadCodec<S> codec, @Nullable S value) {
        String mark = Long.toHexString(ThreadLocalRandom.current().nextLong());
        if (value == null || codec == null) {
            return mark;
        }
        byte[] bytes = codec.encode(value);
        if (bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("The value of signal '" + signal.name() + "' takes " + bytes.length
                + " bytes, and may take " + MAX_BYTES + ". Send less, such as an id");
        }
        return mark + " " + codec.contentType() + " " + Base64.getEncoder().encodeToString(bytes);
    }

    /** What the task had got of the signal when this attempt began, as it is stored, or null for nothing. */
    static @Nullable String stored(ClaimedRow row, SignalRef<?> signal) {
        String all = row.systemMeta().get(KEY);
        return all == null ? null : HeadersJson.decode(all).get(signal.name());
    }

    static String mark(String stored) {
        int end = stored.indexOf(' ');
        return end < 0 ? stored : stored.substring(0, end);
    }

    /** What an attempt that waits for the signal has seen of it, for {@code settle.sql}, which wakes it at once for anything else. */
    static @Nullable String seen(ActiveTaskHandle<?> task, SignalRef<?> signal) {
        String stored = stored(task.row, signal);
        return stored == null || stored.equals(TIMED_OUT) || task.hasRead(signal)
            || mark(stored).equals(task.row.systemMeta().get(WOKEN_BY)) ? stored : UNREAD + mark(stored);
    }

    /** Fails an attempt that was started for a signal the one before it had not looked at, and that hasn't done so either. */
    static Decision checkRead(ActiveTaskHandle<?> task, Decision decision) {
        if (!(decision instanceof Decision.WaitFor w)) {
            return decision;
        }
        String seen = seen(task, w.signal());
        return seen == null || !seen.startsWith(UNREAD) || !seen.equals(task.row.systemMeta().get(WOKEN_BY)) ? decision
            : Decision.retry(new IllegalStateException("The handler waits for the signal '" + w.signal().name()
                + "', which the task has got already. Look at it with task.signal(...) before you wait for it"));
    }

    static <S> Signal<S> read(ActiveTaskHandle<?> task, SignalRef<S> signal, VardeEngine engine) {
        String refusal = refusal(signal, task.topic(), null);
        if (refusal != null) {
            throw new IllegalArgumentException(refusal);
        }
        task.markRead(signal);
        String stored = stored(task.row, signal);
        if (stored == null) {
            return new Signal.NotYet<>();
        }
        if (stored.equals(TIMED_OUT)) {
            return new Signal.TimedOut<>();
        }
        int type = stored.indexOf(' ');
        if (type < 0) {
            return new Signal.Received<>(null);
        }
        int value = stored.lastIndexOf(' ');
        try {
            return new Signal.Received<>(engine.pushes.codec(task.topic(), signal.valueType())
                .decode(Base64.getDecoder().decode(stored.substring(value + 1)), stored.substring(type + 1, value)));
        } catch (RuntimeException e) {
            throw new VardeException("The task has got the signal '" + signal.name() + "', but its value can't be read as "
                + signal.valueType(), e);
        }
    }

    /** What a wait that can never end well comes to: a dead letter, which can be revived once the mistake is corrected. */
    static Decision check(Decision decision, String topic, TopicOptions options) {
        String refusal = decision instanceof Decision.WaitFor w ? refusal(w.signal(), topic, options) : null;
        return refusal == null ? decision : Decision.deadLetter(new IllegalStateException(refusal));
    }

    private static @Nullable String refusal(SignalRef<?> signal, String topic, @Nullable TopicOptions options) {
        if (!signal.topic().name().equals(topic)) {
            return "The signal '" + signal.name() + "' is one of topic '" + signal.topic().name() + "', so a task of topic '" + topic
                + "' never gets it";
        }
        return options == null || options.replaceable() ? null
            : EngineDiagnostics.nonReplaceableTopic(topic, "signals", options).renderPlain();
    }
}
