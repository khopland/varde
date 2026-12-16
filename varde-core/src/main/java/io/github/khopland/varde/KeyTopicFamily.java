package io.github.khopland.varde;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

import io.github.khopland.varde.steps.Pipeline;

/**
 * First-class handle for a dynamic family of payload-less {@link KeyTopic}s keyed by {@code K}
 * (for example, per-{@link java.time.Year} {@code partsnummer} topics), avoiding {@code Void}/{@code null}
 * noise.
 *
 * <p>Obtained via {@link Varde#keyTopicFamily(String, Class)} or {@link Varde#yearlyKeyTopic(String)}.
 * Use {@link #at(Object)} to get a standard {@link KeyTopic} for pushing, and bind handlers with
 * {@link #handleKey(FamilyKeyHandler)}, {@link #handle(TopicFamily.FamilyTaskHandler)},
 * {@link #handleBatch(TopicFamily.FamilyBatchTaskHandler)}, or {@link #handlePipeline(BiConsumer)}.
 *
 * @param <K> family key type
 */
public final class KeyTopicFamily<K> {

    private final TopicFamily<K, Void> delegate;

    KeyTopicFamily(Varde varde, String familyName, Class<K> keyType) {
        this.delegate = new TopicFamily<>(varde, familyName, keyType, TypeRef.of(Void.class));
    }

    /** Convenience SAM handler for payload-less family tasks receiving the family key and task identifier. */
    @FunctionalInterface
    public interface FamilyKeyHandler<K> {
        Decision handle(K key, String identifier) throws Exception;
    }

    // -----------------------------------------------------------------------
    // Accessors
    // -----------------------------------------------------------------------

    public String name() {
        return delegate.name();
    }

    public Class<K> keyType() {
        return delegate.keyType();
    }

    public Varde varde() {
        return delegate.varde();
    }

    /** Returns the validated topic name for {@code key}. */
    public String topicName(K key) {
        return delegate.topicName(key);
    }

    /** Returns a {@link TopicRef} for {@code key}. */
    public TopicRef<Void> ref(K key) {
        return delegate.ref(key);
    }

    /**
     * Returns a standard {@link KeyTopic} handle for {@code key}, supporting all key-only push
     * operations and {@link TopicScope} task-to-task chaining.
     */
    public KeyTopic at(K key) {
        Objects.requireNonNull(key, "key");
        return new KeyTopic(delegate.varde(), delegate.ref(key), delegate.optionsFor(key));
    }

    /** Returns an immutable snapshot of the currently active keys in this family. */
    public Set<K> activeKeys() {
        return delegate.activeKeys();
    }

    /** Returns an immutable snapshot of the encoded string forms of currently active keys. */
    public Set<String> activeKeyStrings() {
        return delegate.activeKeyStrings();
    }

    // -----------------------------------------------------------------------
    // Fluent configuration (before binding)
    // -----------------------------------------------------------------------

    /** Configures custom key encoding/decoding for {@code K}. Must be called before binding. */
    public KeyTopicFamily<K> keyCodec(Function<K, String> encoder, Function<String, K> decoder) {
        delegate.keyCodec(encoder, decoder);
        return this;
    }

    /** Configures custom topic naming for each key. Must be called before binding. */
    public KeyTopicFamily<K> naming(Function<K, String> topicNaming) {
        delegate.naming(topicNaming);
        return this;
    }

    /** Configures uniform {@link TopicOptions} for all keys in this family. Must be called before binding. */
    public KeyTopicFamily<K> options(TopicOptions options) {
        delegate.options(options);
        return this;
    }

    /** Configures per-key {@link TopicOptions} for this family. Must be called before binding. */
    public KeyTopicFamily<K> options(Function<K, TopicOptions> optionsProvider) {
        delegate.options(optionsProvider);
        return this;
    }

    /** Adds static initial keys to this family. Must be called before binding. */
    public KeyTopicFamily<K> keys(Collection<K> keys) {
        delegate.keys(keys);
        return this;
    }

    /** Adds static initial keys to this family. Must be called before binding. */
    @SafeVarargs
    @SuppressWarnings("varargs")
    public final KeyTopicFamily<K> keys(K... keys) {
        Objects.requireNonNull(keys, "keys");
        delegate.keys(Arrays.asList(keys));
        return this;
    }

    // -----------------------------------------------------------------------
    // Handler binding
    // -----------------------------------------------------------------------

    /** Binds a single-task handler receiving the family key and full {@link Task} metadata. */
    public VardeBinding handle(TopicFamily.FamilyTaskHandler<K, Void> handler) {
        return delegate.handle(handler);
    }

    /** Binds a key-only handler receiving the family key and {@link Task#identifier()}. */
    public VardeBinding handleKey(FamilyKeyHandler<K> handler) {
        Objects.requireNonNull(handler, "handler");
        return delegate.handle((key, task) -> handler.handle(key, task.identifier()));
    }

    /** Binds a batch handler for every active key in this family. */
    public VardeBinding handleBatch(TopicFamily.FamilyBatchTaskHandler<K, Void> handler) {
        return delegate.handleBatch(handler);
    }

    /** Binds a {@link Pipeline} handler for every active key in this family. */
    public VardeBinding handlePipeline(BiConsumer<K, Pipeline.Builder<Void>> configurer) {
        return delegate.handlePipeline(configurer);
    }

    // -----------------------------------------------------------------------
    // Runtime activation, deactivation, and change notifications
    // -----------------------------------------------------------------------

    /** Activates {@code key} cluster-wide and mounts its local worker if bound. Idempotent. */
    public boolean activate(K key) {
        return delegate.activate(key);
    }

    /** Deactivates {@code key} cluster-wide and gracefully drains/unmounts its local worker if bound. */
    public boolean deactivate(K key) {
        return delegate.deactivate(key);
    }

    /** Deactivates {@code key} cluster-wide with an explicit local worker {@code drainTimeout}. */
    public boolean deactivate(K key, Duration drainTimeout) {
        return delegate.deactivate(key, drainTimeout);
    }

    /** Registers a listener invoked whenever this family's active key set changes. */
    public AutoCloseable onActiveKeysChanged(Consumer<Set<K>> listener) {
        return delegate.onActiveKeysChanged(listener);
    }

    @Override
    public String toString() {
        return "KeyTopicFamily[" + delegate.name() + ", key=" + delegate.keyType().getSimpleName() + "]";
    }
}
