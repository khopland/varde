package io.github.khopland.varde;

import org.jspecify.annotations.Nullable;

/**
 * What has become of a signal that a task can wait for, as {@link Task#signal} tells it:
 *
 * {@snippet :
 * return switch (task.signal(PAID)) {
 *     case Signal.NotYet<Payment> _ -> Decision.waitFor(PAID, Duration.ofDays(3));
 *     case Signal.Received<Payment>(var payment) -> ship(task, payment);
 *     case Signal.TimedOut<Payment> _ -> cancelOrder(task);
 * };
 * }
 *
 * <p>Once an attempt has seen {@code Received} or {@code TimedOut}, later attempts see the same, unless the task waits for the
 * signal again. {@code Received} may then have a newer value.
 */
public sealed interface Signal<S> {

    /** It has not come, and the task has not waited for it in vain. */
    record NotYet<S>() implements Signal<S> {}

    /** It has come, before the task waited for it or while it did. */
    record Received<S>(@Nullable S value) implements Signal<S> {}

    /** The task waited for it until the timeout. It can't come any more: {@link Varde#signal} tells the sender so. */
    record TimedOut<S>() implements Signal<S> {}
}
