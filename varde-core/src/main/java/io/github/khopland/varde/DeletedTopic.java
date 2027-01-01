package io.github.khopland.varde;

/** Result of {@link TopicAdmin#delete()}: the deleted topic and how many rows went with it. */
public record DeletedTopic(String topic, long deadLetters, long outcomes) {}
