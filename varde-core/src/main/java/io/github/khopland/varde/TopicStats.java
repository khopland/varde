package io.github.khopland.varde;

/** How many tasks of a topic are in each state at the moment. */
public record TopicStats(long ready, long active, long scheduled, long deadLetter, long suspended) {}
