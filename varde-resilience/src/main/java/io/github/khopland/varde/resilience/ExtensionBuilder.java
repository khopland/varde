package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.util.Arrays;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.stream.Collectors;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.extension.SpecResolver;

import org.jspecify.annotations.Nullable;

/** What the builders of this module have in common: a name, and the topics that the extension applies to. */
abstract class ExtensionBuilder<B extends ExtensionBuilder<B>> {

    private final String defaultName;
    private @Nullable String name;
    BiPredicate<String, TopicOptions> appliesTo = (_, _) -> true;

    ExtensionBuilder(String defaultName) {
        this.defaultName = defaultName;
    }

    abstract B self();

    String nameOrDefault() {
        return name != null ? name : defaultName;
    }

    boolean isNamed() {
        return name != null;
    }

    /**
     * The name in logs, metrics, diagnostics and the admin history (default: the kind of extension, such as
     * {@code rate-limit}). Give each a name of its own when there are several of a kind.
     */
    public B name(String name) {
        if (Objects.requireNonNull(name, "name").isBlank()) {
            throw new IllegalArgumentException("name must not be blank");
        }
        this.name = name;
        return self();
    }

    /** Applies only to these topics (default: every topic this node processes). */
    @SafeVarargs
    public final B topics(Class<? extends TopicSpec<?>>... topics) {
        String[] names = new String[Objects.requireNonNull(topics, "topics").length];
        for (int i = 0; i < topics.length; i++) {
            names[i] = SpecResolver.topicName(Objects.requireNonNull(topics[i], "topic"));
        }
        return topicNames(names);
    }

    /** Applies only to the topics with these names (default: every topic this node processes). */
    public B topicNames(String... topicNames) {
        Set<String> names = Arrays.stream(Objects.requireNonNull(topicNames, "topicNames"))
            .map(topic -> Objects.requireNonNull(topic, "topic")).collect(Collectors.toUnmodifiableSet());
        if (names.isEmpty()) {
            throw new IllegalArgumentException("topics must not be empty");
        }
        if (names.stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("topic names must not be blank");
        }
        return appliesTo((topic, _) -> names.contains(topic));
    }

    /** Applies only to topics that match this predicate. */
    public B appliesTo(BiPredicate<String, TopicOptions> appliesTo) {
        this.appliesTo = Objects.requireNonNull(appliesTo, "appliesTo");
        return self();
    }

    static int atLeastOne(int value, String what) {
        if (value < 1) {
            throw new IllegalArgumentException(what + " must be >= 1");
        }
        return value;
    }

    static Duration positive(Duration value, String what) {
        if (Objects.requireNonNull(value, what).isNegative() || value.isZero()) {
            throw new IllegalArgumentException(what + " must be > 0");
        }
        return value;
    }
}
