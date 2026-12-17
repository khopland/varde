package io.github.khopland.varde.crypto;

import java.util.List;
import java.util.Map;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicOptions;

/**
 * Opt-in handler SPI for a batch encrypted Varde topic.
 *
 * <p>Each {@link Task} delivered to {@link #handle(List)} carries the decrypted plaintext payload;
 * call {@link VardeCrypto#decrypted(Task)} to access the subject id, raw identifier, and sensitive
 * headers.
 *
 * @param <T> logical plaintext payload type
 */
@FunctionalInterface
public interface EncryptedBatchTopicHandler<T> extends EncryptedTopicSpec<T> {

    Map<Long, Decision> handle(List<Task<T>> batch) throws Exception;

    /** Optional hook to customize this encrypted topic's {@link TopicOptions}. */
    default void configure(TopicOptions.Builder options) {}
}
