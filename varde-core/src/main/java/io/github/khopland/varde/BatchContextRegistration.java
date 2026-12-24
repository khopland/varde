package io.github.khopland.varde;

import io.github.khopland.varde.extension.SpecResolver;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.stream.Stream;

/**
 * Registers a {@link BatchContext} factory on {@link Varde.Builder#batchContext(BatchContextRegistration)}
 * (or as a Spring {@code @Bean} when using {@code varde-spring-boot-starter}).
 *
 * <p>Matching registrations are resolved once per worker topic when the topic starts. Topics with no
 * matching registrations incur zero per-batch overhead.
 *
 * @param <C> concrete {@link BatchContext} type
 */
public record BatchContextRegistration<C extends BatchContext>(
    String name, Factory<C> factory, Set<Class<? super C>> types, BiPredicate<String, TopicOptions> appliesTo
) {

    public BatchContextRegistration {
        Checks.notBlank(name, "BatchContextRegistration name");
        Objects.requireNonNull(factory, "factory");
        types = Collections.unmodifiableSet(new LinkedHashSet<>(types));
        if (types.isEmpty()) {
            throw new IllegalStateException("BatchContextRegistration '" + name + "' must bind at least one type");
        }
    }

    /**
     * Creates one {@link BatchContext} instance for a claimed batch on {@code topic}.
     *
     * @param <C> concrete {@link BatchContext} type
     */
    @FunctionalInterface
    public interface Factory<C extends BatchContext> {
        C create(String topic, List<? extends Task<?>> tasks) throws Exception;
    }

    /** Registers a context exposed under one type for all worker topics. */
    public static <C extends BatchContext> BatchContextRegistration<C> of(
        Class<? super C> type,
        Factory<C> factory
    ) {
        return builder(type.getSimpleName(), factory).bind(type).build();
    }

    /**
     * Registers a context exposed under two types (for example a producer interface and a consumer
     * interface) for all worker topics.
     */
    public static <C extends BatchContext> BatchContextRegistration<C> of(
        Class<? super C> firstType,
        Class<? super C> secondType,
        Factory<C> factory
    ) {
        return builder(firstType.getSimpleName(), factory).bind(firstType).bind(secondType).build();
    }

    public static <C extends BatchContext> Builder<C> builder(String name, Factory<C> factory) {
        return new Builder<>(name, factory);
    }

    public boolean appliesTo(String topic, TopicOptions options) {
        return appliesTo.test(topic, options);
    }

    public C create(String topic, List<? extends Task<?>> tasks) throws Exception {
        return Objects.requireNonNull(factory.create(topic, tasks),
            "BatchContextRegistration '" + name + "' factory returned null");
    }

    public static final class Builder<C extends BatchContext> {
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

        /** Restricts this context to the given topic specs (default: all worker topics). */
        @SafeVarargs
        @SuppressWarnings("varargs")
        public final Builder<C> topics(Class<? extends TopicSpec<?>>... topics) {
            return topicNames(Stream.of(topics).map(SpecResolver::topicName).toArray(String[]::new));
        }

        /** Restricts this context to the given topic names (default: all worker topics). */
        public Builder<C> topicNames(String... topicNames) {
            Set<String> names = Set.copyOf(List.of(topicNames));
            return appliesTo((topic, options) -> names.contains(topic));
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

        public BatchContextRegistration<C> build() {
            return new BatchContextRegistration<>(name, factory, types, appliesTo);
        }
    }
}
