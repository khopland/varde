package io.github.khopland.varde.crypto;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * Envelope-level encryption facade for Varde:
 * <ul>
 *   <li>Encrypts subjectId, payload, raw identifier, and sensitive headers inside AES-256-GCM bound
 *       to full envelope header + topic + token AAD.</li>
 *   <li>Replaces plaintext PII {@code identifier} with a per-subject deterministic HMAC-SHA256 token
 *       whose subkey is destroyed on {@link KeyProvider#shred(String)}.</li>
 *   <li>Scrubs decode and handler throwables so PII never leaks into {@code dead_letter.last_error}.</li>
 *   <li>Handles GDPR crypto-shredded subjects cleanly via {@link OnShredded}.</li>
 * </ul>
 */
public final class VardeCrypto {

    public enum OnShredded {
        /** Automatically record outcome CANCELLED when a subject's key has been shredded. */
        CANCEL,
        /** Move to dead_letter with a scrubbed message when a subject's key has been shredded. */
        DEAD_LETTER
    }

    private final KeyProvider keyProvider;
    private final PayloadCodecs innerCodecs;
    private final OnShredded onShredded;
    private final Function<Throwable, Throwable> errorScrubber;

    public VardeCrypto(KeyProvider keyProvider, PayloadCodecs innerCodecs) {
        this(keyProvider, innerCodecs, OnShredded.CANCEL, VardeCrypto::defaultScrub);
    }

    public VardeCrypto(
        KeyProvider keyProvider,
        PayloadCodecs innerCodecs,
        OnShredded onShredded,
        Function<Throwable, Throwable> errorScrubber
    ) {
        this.keyProvider = Objects.requireNonNull(keyProvider, "keyProvider");
        this.innerCodecs = PayloadCodecs.chain(List.of(
            Objects.requireNonNull(innerCodecs, "innerCodecs"),
            PayloadCodecs.builtIn()
        ));
        this.onShredded = Objects.requireNonNull(onShredded, "onShredded");
        this.errorScrubber = Objects.requireNonNull(errorScrubber, "errorScrubber");
    }

    /** Returns the raw binary {@link TopicRef} used on the wire for an encrypted logical topic. */
    public static TopicRef<byte[]> wireTopic(TopicRef<?> logicalTopic) {
        return TopicRef.of(logicalTopic.name(), byte[].class);
    }

    /**
     * Computes the per-subject deterministic HMAC-SHA256 identifier token stored in {@code run_queue.identifier}.
     * Destroying the subject via {@link KeyProvider#shred(String)} also destroys the tokenization subkey.
     */
    public String tokenizeIdentifier(String subjectId, String rawIdentifier) {
        byte[] tokKey = keyProvider.tokenizationKeyFor(subjectId);
        return EnvelopeCrypto.tokenizeIdentifier(tokKey, rawIdentifier);
    }

    /** Creates an encrypted {@link TaskDraft} containing zero plaintext PII in identifier, headers, or payload. */
    public <T> TaskDraft<byte[]> encryptDraft(
        TopicRef<T> logicalTopic,
        String subjectId,
        String rawIdentifier,
        @Nullable T payload,
        Map<String, String> sensitiveHeaders
    ) {
        return encryptDraft(logicalTopic, subjectId, rawIdentifier, payload, sensitiveHeaders, Insertion.APPEND, null);
    }

    public <T> TaskDraft<byte[]> encryptDraft(
        TopicRef<T> logicalTopic,
        String subjectId,
        String rawIdentifier,
        @Nullable T payload,
        Map<String, String> sensitiveHeaders,
        Insertion insertion,
        @Nullable Duration delay
    ) {
        PayloadCodec<T> codec = resolveCodec(logicalTopic.payloadType());
        byte[] plainPayload = payload != null ? codec.encode(payload) : null;
        KeyProvider.SubjectKey subjectKey = keyProvider.activeKeyFor(subjectId);
        String token = tokenizeIdentifier(subjectId, rawIdentifier);
        byte[] sealed = EnvelopeCrypto.seal(
            subjectKey,
            subjectId,
            logicalTopic.name(),
            token,
            rawIdentifier,
            sensitiveHeaders,
            plainPayload
        );

        TaskDraft.Builder<byte[]> b = TaskDraft.builder(wireTopic(logicalTopic), token)
            .payload(sealed)
            .insertion(insertion);
        if (delay != null) {
            b.delay(delay);
        }
        return b.build();
    }

    /** Wraps a logical handler with transparent envelope decryption, shredded-key handling, and full error scrubbing. */
    public <T> TaskHandler<byte[]> decryptingHandler(TopicRef<T> logicalTopic, DecryptedHandler<T> handler) {
        PayloadCodec<T> codec = resolveCodec(logicalTopic.payloadType());
        return wireTask -> {
            byte[] envelope = wireTask.payload();
            if (envelope == null) {
                return Decision.deadLetter(new RedactedException("Missing encrypted envelope"));
            }
            EnvelopeCrypto.DecryptedInner inner;
            try {
                inner = EnvelopeCrypto.open(keyProvider, logicalTopic.name(), wireTask.identifier(), envelope);
            } catch (SubjectShreddedException e) {
                return switch (onShredded) {
                    case CANCEL -> Decision.cancelled();
                    case DEAD_LETTER -> Decision.deadLetter(new RedactedException("Subject key shredded"));
                };
            } catch (Throwable t) {
                if (isFatalError(t)) {
                    throw (Error) t;
                }
                return Decision.deadLetter(errorScrubber.apply(t));
            }

            // M-1: Scrub decode failures too (e.g., Jackson errors echoing offending PII values)
            T decoded;
            try {
                decoded = inner.payload() != null ? codec.decode(inner.payload()) : null;
            } catch (Throwable t) {
                if (isFatalError(t)) {
                    throw (Error) t;
                }
                return Decision.deadLetter(errorScrubber.apply(t));
            }

            DecryptedTask<T> decrypted = new DecryptedTask<>(
                wireTask,
                inner.subjectId(),
                inner.rawIdentifier(),
                decoded,
                inner.sensitiveHeaders()
            );
            try {
                Decision decision = handler.handle(decrypted);
                return scrubDecision(decision);
            } catch (Throwable t) {
                if (isFatalError(t)) {
                    throw (Error) t;
                }
                if (t instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                return Decision.retry(errorScrubber.apply(t));
            }
        };
    }

    private Decision scrubDecision(Decision decision) {
        return switch (decision) {
            case Decision.Retry r -> new Decision.Retry(errorScrubber.apply(r.cause()), r.retryAfter(), r.counted());
            case Decision.DeadLetter dl -> Decision.deadLetter(errorScrubber.apply(dl.cause()));
            default -> decision;
        };
    }

    private static boolean isFatalError(Throwable t) {
        return t instanceof VirtualMachineError && !(t instanceof StackOverflowError);
    }

    private static Throwable defaultScrub(Throwable t) {
        return new RedactedException("Scrubbed failure [" + t.getClass().getSimpleName() + "]");
    }

    @SuppressWarnings("unchecked")
    private <T> PayloadCodec<T> resolveCodec(TypeRef<T> typeRef) {
        PayloadCodec<?> codec = innerCodecs.codecFor(typeRef);
        if (codec == null) {
            throw new VardeException("No inner PayloadCodec registered for " + typeRef);
        }
        return (PayloadCodec<T>) codec;
    }

    @FunctionalInterface
    public interface DecryptedHandler<T> {
        Decision handle(DecryptedTask<T> task) throws Exception;
    }

    /** Decrypted view of a task including raw subjectId, raw identifier, payload, and decrypted sensitive headers. */
    public record DecryptedTask<T>(
        Task<byte[]> wireTask,
        String subjectId,
        String rawIdentifier,
        @Nullable T payload,
        Map<String, String> sensitiveHeaders
    ) {}

    /** Marker exception carrying only scrubbed non-PII diagnostic text. */
    public static final class RedactedException extends RuntimeException {
        public RedactedException(String safeMessage) {
            super(safeMessage, null, true, false);
        }
    }
}
