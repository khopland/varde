/**
 * Feed sources for the web: {@link io.github.khopland.varde.feed.web.WebFeedSource} for Atom,
 * RSS and JSON Feed documents, {@link io.github.khopland.varde.feed.web.SseSource} for
 * Server-Sent Events, and {@link io.github.khopland.varde.feed.web.LogSource} for a log of
 * framed records (JSON Text Sequences, NDJSON, length-prefixed) in a file or behind HTTP ranges.
 * Nothing here is null unless marked {@code @Nullable}.
 */
@NullMarked
package io.github.khopland.varde.feed.web;

import org.jspecify.annotations.NullMarked;
