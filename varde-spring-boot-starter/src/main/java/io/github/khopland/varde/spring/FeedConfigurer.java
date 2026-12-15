package io.github.khopland.varde.spring;

import io.github.khopland.varde.feed.VardeFeeds;

/**
 * Callback bean for contributing feeds to {@link VardeFeeds}, mirroring {@link VardeConfigurer}.
 *
 * <p>{@code VardeFeedAutoConfiguration} builds {@link VardeFeeds} before {@code VardeAutoConfiguration}, so a
 * {@link VardeConfigurer} cannot add feeds: feeds need this separate hook.
 */
@FunctionalInterface
public interface FeedConfigurer {

    void configure(VardeFeeds.Builder builder);
}
