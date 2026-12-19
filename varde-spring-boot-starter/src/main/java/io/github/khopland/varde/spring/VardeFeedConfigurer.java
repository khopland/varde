package io.github.khopland.varde.spring;

import io.github.khopland.varde.feed.VardeFeeds;

/**
 * Callback bean for adjusting the {@link VardeFeeds.Builder} before the auto-configured {@link VardeFeeds} is built,
 * as {@link VardeConfigurer} does for {@code Varde.Builder}. Runs after the {@code varde.feed.*} properties are applied,
 * in {@link org.springframework.core.annotation.Order @Order}.
 */
@FunctionalInterface
public interface VardeFeedConfigurer {

    void configure(VardeFeeds.Builder builder);
}
