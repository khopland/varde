package io.github.khopland.varde;

public record TopicStats(long ready, long active, long scheduled, long deadLetter, long suspended) {}
