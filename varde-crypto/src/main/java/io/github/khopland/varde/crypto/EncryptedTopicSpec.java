package io.github.khopland.varde.crypto;

import io.github.khopland.varde.TopicSpec;

/**
 * Opt-in typed identity contract for an AES-256-GCM encrypted Varde topic.
 *
 * <p>Handlers that implement {@link EncryptedTopicHandler} or {@link EncryptedBatchTopicHandler}
 * explicitly opt into envelope encryption, tokenized identifiers, and error scrubbing via
 * {@link VardeCrypto}. Standard {@link io.github.khopland.varde.TopicHandler} topics remain plain
 * and directly inspectable in Postgres.
 *
 * <p>The topic Varde itself sees carries the sealed envelope, so this is a {@code TopicSpec<byte[]>}:
 * {@code varde.push(NoticesHandler.class, id, notice)} does not compile, and plaintext cannot reach
 * an encrypted topic by accident. Push through {@link VardeCrypto#push} or
 * {@link VardeCrypto#encryptDraft} instead.
 *
 * @param <T> logical plaintext payload type
 */
public interface EncryptedTopicSpec<T> extends TopicSpec<byte[]> {}
