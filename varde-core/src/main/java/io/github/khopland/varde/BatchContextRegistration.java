package io.github.khopland.varde;

import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;

/**
 * Registers a {@link BatchContext} factory on {@link Varde.Builder#batchContext(BatchContextRegistration)}
 * (or as a Spring {@code @Bean} when using {@code varde-spring-boot-starter}).
 *
 * <p>Matching registrations are resolved once per worker topic when the topic starts. Topics with no
 * matching registrations incur zero per-batch overhead.
 *
 * @param <C> concrete {@link BatchContext} type
 */
public final class BatchContextRegistration<C extends BatchContext> {

    /**
     * Creates one {@link BatchContext} instance for a claimed batch on {@code topic}.
     *
     * @param <C> concrete {@link BatchContext} type
     */
    @FunctionalInterface
    public interface Factory<C extends BatchContext> {
        C create(String topic, List<? extends Task<?>> tasks) throws Exception;
    }

    private final String name;
    private final Factory<C> factory;
    private final Set<Class<? super C>> types;
    private final BiPredicate<String, TopicOptions> appliesTo;

    private BatchContextRegistration(
        String name,
        Factory<C> factory,
        Set<Class<? super C>> types,
        BiPredicate<String, TopicOptions> appliesTo
    ) {
        this.name = name;
        this.factory = factory;
        this.types = Collections.unmodifiableSet(new LinkedHashSet<>(types));
        this.appliesTo = appliesTo;
    }

    /** Registers a context exposed under one type for all worker topics. */
    public static <C extends BatchContext> BatchContextRegistration<C> of(
        Class<? super C> type,
        Factory<C> factory
    ) {
        Objects.requireNonNull(type, "type");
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
        Objects.requireNonNull(firstType, "firstType");
        Objects.requireNonNull(secondType, "secondType");
        return builder(firstType.getSimpleName(), factory).bind(firstType).bind(secondType).build();
    }

    public static <C extends BatchContext> Builder<C> builder(String name, Factory<C> factory) {
        return new Builder<>(name, factory);
    }

    public String name() {
        return name;
    }

    public Set<Class<? super C>> types() {
        return types;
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
            Objects.requireNonNull(name, "name");
            if (name.isBlank()) {
                throw new IllegalArgumentException("BatchContextRegistration name must not be blank");
            }
            this.name = name;
            this.factory = Objects.requireNonNull(factory, "factory");
        }

        /** Exposes the created context via {@link Task#context(Class)} under {@code type}. */
        public Builder<C> bind(Class<? super C> type) {
            this.types.add(Objects.requireNonNull(type, "type"));
            return this;
        }

        /** Restricts this context to the given topic specs (default: all worker topics). */
        @SafeVarargs
        public final Builder<C> topics(Class<? extends TopicSpec<?>>... topics) {
            Objects.requireNonNull(topics, "topics");
            Set<String> names = new HashSet<>();
            for (Class<? extends TopicSpec<?>> topic : topics) {
                names.add(SpecResolver.topicName(Objects.requireNonNull(topic, "topic")));
            }
            return appliesTo((topic, options) -> names.contains(topic));
        }

        /** Restricts this context to the given topic names (default: all worker topics). */
        public Builder<C> topicNames(String... topicNames) {
            Objects.requireNonNull(topicNames, "topicNames");
            Set<String> names = new HashSet<>();
            for (String topicName : topicNames) {
                names.add(Objects.requireNonNull(topicName, "topicName"));
            }
            return appliesTo((topic, options) -> names.contains(topic));
        }

        /** Restricts this context to the given topics (default: all worker topics). */
        public Builder<C> topics(Topic<?>... topics) {
            Objects.requireNonNull(topics, "topics");
            Set<String> names = new HashSet<>();
            for (Topic<?> topic : topics) {
                names.add(Objects.requireNonNull(topic, "topic").name());
            }
            return appliesTo((topic, options) -> names.contains(topic));
        }

        /** Restricts this context to topics matching {@code predicate} (default: all worker topics). */
        public Builder<C> appliesTo(BiPredicate<String, TopicOptions> predicate) {
            this.appliesTo = Objects.requireNonNull(predicate, "predicate");
            return this;
        }

        public BatchContextRegistration<C> build() {
            if (types.isEmpty()) {
                throw new IllegalStateException(
                    "BatchContextRegistration '" + name + "' must bind at least one type");
            }
            return new BatchContextRegistration<>(name, factory, types, appliesTo);
        }
    }
}
