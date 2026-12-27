package io.github.khopland.varde.extension;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;


import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.stream.Stream;

/**
 * Registers a {@link ClaimContext} factory on {@link Varde.Builder#claimContext(ClaimContextRegistration)}
 * (or as a Spring {@code @Bean} when using {@code varde-spring-boot-starter}).
 *
 * <p>Matching registrations are resolved once per worker topic when the topic starts. Topics with no
 * matching registrations incur zero per-batch overhead.
 *
 * @param <C> concrete {@link ClaimContext} type
 */
public record ClaimContextRegistration<C extends ClaimContext>(
    String name, Factory<C> factory, Set<Class<? super C>> types, BiPredicate<String, TopicOptions> appliesTo
) {

    public ClaimContextRegistration {
        if (Objects.requireNonNull(name, "ClaimContextRegistration name").isBlank()) {
            throw new IllegalArgumentException("ClaimContextRegistration name must not be blank");
        }
        Objects.requireNonNull(factory, "factory");
        types = Collections.unmodifiableSet(new LinkedHashSet<>(types));
        if (types.isEmpty()) {
            throw new IllegalStateException("ClaimContextRegistration '" + name + "' must bind at least one type");
        }
    }

    /**
     * Creates one {@link ClaimContext} instance for a claimed batch on {@code topic}.
     *
     * @param <C> concrete {@link ClaimContext} type
     */
    @FunctionalInterface
    public interface Factory<C extends ClaimContext> {
        C create(String topic, List<? extends Task<?>> tasks) throws Exception;
    }

    /** Registers a context exposed under one type for all worker topics. */
    public static <C extends ClaimContext> ClaimContextRegistration<C> of(
        Class<? super C> type,
        Factory<C> factory
    ) {
        return builder(type.getSimpleName(), factory).bind(type).build();
    }

    /**
     * Registers a context exposed under two types (for example a producer interface and a consumer
     * interface) for all worker topics.
     */
    public static <C extends ClaimContext> ClaimContextRegistration<C> of(
        Class<? super C> firstType,
        Class<? super C> secondType,
        Factory<C> factory
    ) {
        return builder(firstType.getSimpleName(), factory).bind(firstType).bind(secondType).build();
    }

    public static <C extends ClaimContext> Builder<C> builder(String name, Factory<C> factory) {
        return new Builder<>(name, factory);
    }

    public boolean appliesTo(String topic, TopicOptions options) {
        return appliesTo.test(topic, options);
    }

    public C create(String topic, List<? extends Task<?>> tasks) throws Exception {
        return Objects.requireNonNull(factory.create(topic, tasks),
            "ClaimContextRegistration '" + name + "' factory returned null");
    }

    public static final class Builder<C extends ClaimContext> {
        private final String name;
        private final Factory<C> factory;
        private final Set<Class<? super C>> types = new LinkedHashSet<>();
        private BiPredicate<String, TopicOptions> appliesTo = (topic, options) -> true;

        private Builder(String name, Factory<C> factory) {
            this.name = name;
            this.factory = factory;
        }

        /** Exposes the created context via {@link Task#context(Class)} under {@code type}. */
        public Builder<C> bind(Class<? super C> type) {
            this.types.add(Objects.requireNonNull(type, "type"));
            return this;
        }

        /** Restricts this context to the given topic names (default: all worker topics). */
        public Builder<C> topicNames(String... topicNames) {
            Set<String> names = Set.copyOf(List.of(topicNames));
            return appliesTo((topic, options) -> names.contains(topic));
        }

        /** Restricts this context to the given topics (default: all worker topics). */
        public Builder<C> topics(TopicRef<?>... topics) {
            return topicNames(Stream.of(topics).map(TopicRef::name).toArray(String[]::new));
        }

        /** Restricts this context to the given topics (default: all worker topics). */
        public Builder<C> topics(Topic<?>... topics) {
            return topicNames(Stream.of(topics).map(Topic::name).toArray(String[]::new));
        }

        /** Restricts this context to topics matching {@code predicate} (default: all worker topics). */
        public Builder<C> appliesTo(BiPredicate<String, TopicOptions> predicate) {
            this.appliesTo = Objects.requireNonNull(predicate, "predicate");
            return this;
        }

        public ClaimContextRegistration<C> build() {
            return new ClaimContextRegistration<>(name, factory, types, appliesTo);
        }
    }
}
