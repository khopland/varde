package io.github.khopland.varde.feed.web;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * An event of a Server-Sent Events stream.
 *
 * @param id   the last event id the stream had set when this event came: its own {@code id:} field, or an earlier event's
 *             if it had none; empty if none had. A read resumes after it
 * @param type its {@code event:} field, or {@code message} if it had none
 * @param data its {@code data:} lines, joined by line feeds
 */
@Experimental
public record ServerSentEvent(String id, String type, String data) {}
