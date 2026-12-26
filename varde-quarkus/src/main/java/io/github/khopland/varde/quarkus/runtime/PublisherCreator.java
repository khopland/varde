package io.github.khopland.varde.quarkus.runtime;

import java.util.Objects;

import io.github.khopland.varde.feed.PublishedFeed;
import io.github.khopland.varde.feed.VardeFeeds;

import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.SyntheticCreationalContext;

/** Makes a bean of a {@link PublishedFeed} interface, which appends to the feed. */
public final class PublisherCreator implements BeanCreator<PublishedFeed<?>> {
    /** The parameter with the interface. */
    public static final String FEED = "feed";

    @Override
    public PublishedFeed<?> create(SyntheticCreationalContext<PublishedFeed<?>> context) {
        Class<?> feed = (Class<?>) Objects.requireNonNull(context.getParams().get(FEED));
        return context.getInjectedReference(VardeFeeds.class).publisher(feed.asSubclass(PublishedFeed.class));
    }
}
