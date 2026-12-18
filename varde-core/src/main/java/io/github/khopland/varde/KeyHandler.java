package io.github.khopland.varde;

/**
 * Handles a single claimed key-only task on a virtual thread.
 */
@FunctionalInterface
public interface KeyHandler {

    Decision handle(String identifier) throws Exception;
}
