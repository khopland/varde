package io.github.khopland.varde.resilience;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;

import io.github.khopland.varde.TopicOptions;

/** The {@code topicNames(...)} (and so {@code topics(...)}) of the resilience builders, validated the same way. */
final class TopicSelection {

    private TopicSelection() {}

    /** Applies to these topic names; there must be at least one, and none blank. */
    static BiPredicate<String, TopicOptions> ofNames(String[] topicNames) {
        Objects.requireNonNull(topicNames, "topicNames");
        Set<String> names = new HashSet<>();
        for (String topic : topicNames) {
            if (Objects.requireNonNull(topic, "topic").isBlank()) {
                throw new IllegalArgumentException("topic names must not be blank");
            }
            names.add(topic);
        }
        if (names.isEmpty()) {
            throw new IllegalArgumentException("topics must not be empty");
        }
        Set<String> allowed = Set.copyOf(names);
        return (topic, options) -> allowed.contains(topic);
    }
}
