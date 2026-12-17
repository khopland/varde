package io.github.khopland.varde.crypto;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TopicOptions;

/**
 * Opt-in handler SPI for a single-task encrypted Varde topic.
 *
 * <p>Wrap via {@link VardeCrypto#wrap(EncryptedTopicSpec)} (or register as a Spring bean when
 * {@code varde-crypto} is configured) to run with transparent envelope decryption, shredded-key
 * handling, and error scrubbing.
 *
 * @param <T> logical plaintext payload type
 */
@FunctionalInterface
public interface EncryptedTopicHandler<T> extends EncryptedTopicSpec<T> {

    Decision handle(VardeCrypto.DecryptedTask<T> task) throws Exception;

    /** Optional hook to customize this encrypted topic's {@link TopicOptions}. */
    default void configure(TopicOptions.Builder options) {}
}
