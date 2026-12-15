package io.github.khopland.varde.steps;

import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

/**
 * Registers a {@link BatchContext} factory and the {@link BatchKey}s it binds into each batch's
 * {@link BatchSupplement}.
 *
 * <p>Register globally on {@link io.github.khopland.varde.Varde.Builder#batchContext} (or expose as
 * a Spring bean for automatic discovery across all matching topics), or attach directly to a single
 * {@link Pipeline.Builder#withContext(BatchContextRegistration)} for unit tests and local wiring.
 *
 * <pre>{@code
 * BatchContextRegistration<SkatteinfoContext> reg =
 *     BatchContextRegistration.builder("skatteinfo", (topic, tasks) -> new SkatteinfoContext(client))
 *         .bind(SKATTEINFO_PRODUCER)
 *         .bind(SKATTEINFO_CONSUMER)
 *         .build();
 * }</pre>
 *
 * @param <C> concrete {@link BatchContext} type
 */
public final class BatchContextRegistration<C extends BatchContext> {

    @FunctionalInterface
    public interface Factory<C extends BatchContext> {
        C create(String topic, List<? extends Task<?>> tasks);
    }

    private final String name;
    private final Factory<C> factory;
    private final Set<BatchKey<? super C>> keys;
    private final BiPredicate<String, TopicOptions> appliesTo;

    private BatchContextRegistration(
        String name,
        Factory<C> factory,
        Set<BatchKey<? super C>> keys,
        BiPredicate<String, TopicOptions> appliesTo
    ) {
        this.name = name;
        this.factory = factory;
        this.keys = Collections.unmodifiableSet(new LinkedHashSet<>(keys));
        this.appliesTo = appliesTo;
    }

    /** Convenience factory binding a context under a single {@link BatchKey}. */
    public static <C extends BatchContext> BatchContextRegistration<C> of(
        BatchKey<? super C> key,
        Factory<C> factory
    ) {
        Objects.requireNonNull(key, "key");
        return builder(key.name(), factory).bind(key).build();
    }

    /** Convenience factory binding a context under two {@link BatchKey}s (e.g. producer + consumer). */
    public static <C extends BatchContext> BatchContextRegistration<C> of(
        BatchKey<? super C> firstKey,
        BatchKey<? super C> secondKey,
        Factory<C> factory
    ) {
        Objects.requireNonNull(firstKey, "firstKey");
        Objects.requireNonNull(secondKey, "secondKey");
        return builder(firstKey.name(), factory).bind(firstKey).bind(secondKey).build();
    }

    public static <C extends BatchContext> Builder<C> builder(String name, Factory<C> factory) {
        return new Builder<>(name, factory);
    }

    public String name() {
        return name;
    }

    public Set<BatchKey<? super C>> keys() {
        return keys;
    }

    public boolean appliesTo(String topic, TopicOptions options) {
        return appliesTo.test(topic, options);
    }

    C create(String topic, List<? extends Task<?>> tasks) {
        return Objects.requireNonNull(factory.create(topic, tasks),
            "BatchContextRegistration '" + name + "' factory returned null");
    }

    @SuppressWarnings("unchecked")
    void bindInto(SupplementStore store, C context) {
        for (BatchKey<? super C> key : keys) {
            store.putBatch((BatchKey<Object>) key, context);
        }
    }

    public static final class Builder<C extends BatchContext> {
        private final String name;
        private final Factory<C> factory;
        private final Set<BatchKey<? super C>> keys = new LinkedHashSet<>();
        private BiPredicate<String, TopicOptions> appliesTo = (topic, options) -> true;

        private Builder(String name, Factory<C> factory) {
            Objects.requireNonNull(name, "name");
            if (name.isBlank()) {
                throw new IllegalArgumentException("BatchContextRegistration name must not be blank");
            }
            this.name = name;
            this.factory = Objects.requireNonNull(factory, "factory");
        }

        /** Exposes the created context in {@link BatchSupplement} under {@code key}. */
        public Builder<C> bind(BatchKey<? super C> key) {
            this.keys.add(Objects.requireNonNull(key, "key"));
            return this;
        }

        /** Restricts this context to the given topics (default: all topics). */
        public Builder<C> topics(TopicRef<?>... topics) {
            Set<String> names = new HashSet<>();
            for (TopicRef<?> topic : topics) {
                names.add(Objects.requireNonNull(topic, "topic").name());
            }
            return appliesTo((topic, options) -> names.contains(topic));
        }

        /** Restricts this context to topics matching {@code predicate} (default: all topics). */
        public Builder<C> appliesTo(BiPredicate<String, TopicOptions> predicate) {
            this.appliesTo = Objects.requireNonNull(predicate, "predicate");
            return this;
        }

        public BatchContextRegistration<C> build() {
            if (keys.isEmpty()) {
                throw new IllegalStateException(
                    "BatchContextRegistration '" + name + "' must bind at least one BatchKey");
            }
            return new BatchContextRegistration<>(name, factory, keys, appliesTo);
        }
    }
}
