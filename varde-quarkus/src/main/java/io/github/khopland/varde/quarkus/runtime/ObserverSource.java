package io.github.khopland.varde.quarkus.runtime;

import java.util.List;

/** Has an observer to use next to those of the application, unless it already has one like it. */
public interface ObserverSource<O> {
    void addTo(List<O> observers);
}
