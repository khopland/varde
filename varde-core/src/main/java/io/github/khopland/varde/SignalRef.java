package io.github.khopland.varde;

import java.util.Objects;

/**
 * Names a signal that tasks of a topic can wait for, with the type of the value it brings.
 *
 * <p>Declare one constant per signal, and share it between the handler that waits, whoever signals, and tests:
 *
 * {@snippet :
 * public static final SignalRef<Payment> PAID = SignalRef.of(ORDERS, "paid", Payment.class);
 * public static final SignalRef<Void> APPROVED = SignalRef.keyOnly(ORDERS, "approved");
 * }
 *
 * <p>The topic has to be {@link TopicOptions.Builder#replaceable(boolean) replaceable}, since that is what makes its tasks quick to
 * find by their identifier.
 *
 * @param topic the topic whose tasks wait
 * @param name  what tells it from other signals of the topic. Waiting tasks store it, so don't rename it while there are any
 * @param valueType the type of the value ({@code Void} for a signal without one)
 * @see Decision#waitFor
 * @see Varde#signal
 */
public record SignalRef<S>(TopicRef<?> topic, String name, TypeRef<S> valueType) {

    public SignalRef {
        Objects.requireNonNull(topic, "topic");
        TopicRef.requireName(name, "SignalRef");
        Objects.requireNonNull(valueType, "valueType");
    }

    public static <S> SignalRef<S> of(TopicRef<?> topic, String name, Class<S> valueType) {
        return new SignalRef<>(topic, name, TypeRef.of(Objects.requireNonNull(valueType, "valueType")));
    }

    public static <S> SignalRef<S> of(TopicRef<?> topic, String name, TypeRef<S> valueType) {
        return new SignalRef<>(topic, name, valueType);
    }

    /** A signal that brings no value. */
    public static SignalRef<Void> keyOnly(TopicRef<?> topic, String name) {
        return new SignalRef<>(topic, name, TypeRef.of(Void.class));
    }
}
