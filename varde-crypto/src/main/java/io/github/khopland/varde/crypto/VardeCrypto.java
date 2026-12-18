package io.github.khopland.varde.crypto;

import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.ForwardingTask;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.extension.InternalTopic;


import org.jspecify.annotations.Nullable;

/**
 * Envelope-level encryption facade for Varde:
 * <ul>
 *   <li>Encrypts subjectId, payload, raw identifier, and sensitive headers inside AES-256-GCM bound
 *       to full envelope header + topic + token AAD.</li>
 *   <li>Replaces plaintext PII {@code identifier} with a per-subject deterministic HMAC-SHA256 token
 *       whose subkey is destroyed on {@link KeyProvider#shred(String)}.</li>
 *   <li>Scrubs decode and handler throwables so PII never leaks into {@code dead_letter.last_error},
 *       and redacts filter reasons, suspend reasons and success details before they are stored.</li>
 *   <li>Dead-letters tasks whose envelope is missing, malformed or fails authentication, but retries
 *       (with a scrubbed error) when the {@link KeyProvider} itself fails, e.g. a database or KMS outage.</li>
 *   <li>Wraps single-task handlers ({@link #decryptingHandler}) and batch handlers
 *       ({@link #decryptingBatchHandler}).</li>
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

    private static final String REDACTED_REASON = "Redacted";

    private final KeyProvider keyProvider;
    private final PayloadCodecs innerCodecs;
    private final OnShredded onShredded;
    private final Function<Throwable, Throwable> errorScrubber;

    public VardeCrypto(KeyProvider keyProvider, PayloadCodecs innerCodecs) {
        this(keyProvider, innerCodecs, OnShredded.CANCEL, VardeCrypto::defaultScrub);
    }

    public VardeCrypto(KeyProvider keyProvider, PayloadCodecs innerCodecs, OnShredded onShredded) {
        this(keyProvider, innerCodecs, onShredded, VardeCrypto::defaultScrub);
    }

    public VardeCrypto(
        KeyProvider keyProvider,
        PayloadCodecs innerCodecs,
        OnShredded onShredded,
        Function<Throwable, Throwable> errorScrubber
    ) {
        this.keyProvider = Objects.requireNonNull(keyProvider, "keyProvider");
        // Built-ins last so String, byte[] and Void work even when innerCodecs (e.g. Jackson) defers them
        this.innerCodecs = PayloadCodecs.chain(List.of(
            Objects.requireNonNull(innerCodecs, "innerCodecs"),
            PayloadCodecs.builtIn()
        ));
        this.onShredded = Objects.requireNonNull(onShredded, "onShredded");
        this.errorScrubber = Objects.requireNonNull(errorScrubber, "errorScrubber");
    }

    /** Resolves the logical topic name and payload type for an encrypted topic spec/handler class. */
    public static <T> SpecResolver.TopicDescriptor<T> resolveEncryptedTopic(Class<? extends EncryptedTopicSpec<T>> topic) {
        return new SpecResolver.TopicDescriptor<>(
            SpecResolver.topicName(topic),
            SpecResolver.resolveTypeRef(topic, EncryptedTopicSpec.class, 0)
        );
    }

    /**
     * Computes the per-subject deterministic HMAC-SHA256 identifier token stored in {@code run_queue.identifier}.
     * Destroying the subject via {@link KeyProvider#shred(String)} also destroys the tokenization subkey.
     */
    public String tokenizeIdentifier(String subjectId, String rawIdentifier) {
        byte[] tokKey = keyProvider.tokenizationKeyFor(subjectId);
        return EnvelopeCrypto.tokenizeIdentifier(tokKey, rawIdentifier);
    }

    /** Enqueues an encrypted task directly on {@code varde}. */
    public <T> PushResult push(
        Varde varde,
        Class<? extends EncryptedTopicSpec<T>> logicalTopic,
        String subjectId,
        String rawIdentifier,
        @Nullable T payload,
        Map<String, String> sensitiveHeaders
    ) {
        Objects.requireNonNull(varde, "varde");
        return varde.push(encryptDraft(logicalTopic, subjectId, rawIdentifier, payload, sensitiveHeaders));
    }

    /** Creates an encrypted {@link TaskDraft} containing zero plaintext PII in identifier, headers, or payload. */
    public <T> TaskDraft<byte[]> encryptDraft(
        Class<? extends EncryptedTopicSpec<T>> logicalTopic,
        String subjectId,
        String rawIdentifier,
        @Nullable T payload,
        Map<String, String> sensitiveHeaders
    ) {
        return encryptDraft(logicalTopic, subjectId, rawIdentifier, payload, sensitiveHeaders, Insertion.APPEND, null);
    }

    public <T> TaskDraft<byte[]> encryptDraft(
        Class<? extends EncryptedTopicSpec<T>> logicalTopic,
        String subjectId,
        String rawIdentifier,
        @Nullable T payload,
        Map<String, String> sensitiveHeaders,
        Insertion insertion,
        @Nullable Duration delay
    ) {
        SpecResolver.TopicDescriptor<T> desc = resolveEncryptedTopic(logicalTopic);
        PayloadCodec<T> codec = resolveCodec(desc.payloadType());
        byte[] plainPayload = payload != null ? codec.encode(payload) : null;
        KeyProvider.SubjectKey subjectKey = keyProvider.activeKeyFor(subjectId);
        String token = EnvelopeCrypto.tokenizeIdentifier(
            keyProvider.tokenizationKeyFor(subjectId, subjectKey), rawIdentifier);
        byte[] sealed = EnvelopeCrypto.seal(
            subjectKey,
            subjectId,
            desc.name(),
            token,
            rawIdentifier,
            sensitiveHeaders,
            plainPayload
        );

        TaskDraft.Builder<byte[]> b = TaskDraft.builderInternal(desc.name(), TypeRef.of(byte[].class), token)
            .payload(sealed)
            .insertion(insertion);
        if (delay != null) {
            b.delay(delay);
        }
        return b.build();
    }

    /**
     * Wraps an opt-in {@link EncryptedTopicHandler} or {@link EncryptedBatchTopicHandler} into an
     * {@link InternalTopic} for registration on {@link Varde}.
     */
    @SuppressWarnings("unchecked")
    public <T> InternalTopic<byte[]> wrap(EncryptedTopicSpec<T> handler) {
        Objects.requireNonNull(handler, "handler");
        boolean isSingle = handler instanceof EncryptedTopicHandler<?>;
        boolean isBatch = handler instanceof EncryptedBatchTopicHandler<?>;
        if (isSingle && isBatch) {
            throw new IllegalArgumentException(
                handler.getClass().getName() + " cannot implement both EncryptedTopicHandler and EncryptedBatchTopicHandler");
        }
        if (handler instanceof EncryptedTopicHandler<?> single) {
            EncryptedTopicHandler<T> typed = (EncryptedTopicHandler<T>) single;
            SpecResolver.TopicDescriptor<T> desc =
                resolveEncryptedTopic((Class<? extends EncryptedTopicSpec<T>>) handler.getClass());
            return InternalTopic.configured(
                desc.name(),
                TypeRef.of(byte[].class),
                typed::configure,
                decryptingHandler(desc, typed::handle)
            );
        }
        if (handler instanceof EncryptedBatchTopicHandler<?> batch) {
            EncryptedBatchTopicHandler<T> typed = (EncryptedBatchTopicHandler<T>) batch;
            SpecResolver.TopicDescriptor<T> desc =
                resolveEncryptedTopic((Class<? extends EncryptedTopicSpec<T>>) handler.getClass());
            return InternalTopic.configuredBatch(
                desc.name(),
                TypeRef.of(byte[].class),
                typed::configure,
                decryptingBatchHandler(desc, typed::handle)
            );
        }
        throw new IllegalArgumentException(
            handler.getClass().getName() + " must implement EncryptedTopicHandler or EncryptedBatchTopicHandler");
    }

    /**
     * Wraps a {@link TaskHandler} for an encrypted topic so it receives a decrypted {@link Task} view
     * with transparent envelope decryption and error scrubbing.
     */
    public <T> InternalTopic<byte[]> wrapTaskHandler(
        Class<? extends EncryptedTopicSpec<T>> logicalTopic,
        TopicOptions options,
        TaskHandler<T> handler
    ) {
        SpecResolver.TopicDescriptor<T> desc = resolveEncryptedTopic(logicalTopic);
        return InternalTopic.of(
            desc.name(),
            TypeRef.of(byte[].class),
            Objects.requireNonNull(options, "options"),
            decryptingTaskHandler(desc, handler)
        );
    }

    /** Wraps a logical handler with transparent envelope decryption, shredded-key handling, and full error scrubbing. */
    public <T> TaskHandler<byte[]> decryptingHandler(Class<? extends EncryptedTopicSpec<T>> logicalTopic, DecryptedHandler<T> handler) {
        return decryptingHandler(resolveEncryptedTopic(logicalTopic), handler);
    }

    private <T> TaskHandler<byte[]> decryptingHandler(SpecResolver.TopicDescriptor<T> desc, DecryptedHandler<T> handler) {
        PayloadCodec<T> codec = resolveCodec(desc.payloadType());
        return wireTask -> switch (open(desc.name(), codec, wireTask)) {
            case Opening.Rejected<T>(Decision rejection) -> rejection;
            case Opening.Opened<T>(DecryptedTask<T> decrypted) -> handleOne(handler, decrypted);
        };
    }

    /**
     * Like {@link #decryptingHandler}, but hands a plain {@link TaskHandler} a {@link Task} view of the decrypted
     * task, so code written against {@code Task<T>} runs unchanged on the encrypted topic.
     */
    public <T> TaskHandler<byte[]> decryptingTaskHandler(Class<? extends EncryptedTopicSpec<T>> logicalTopic, TaskHandler<T> handler) {
        return decryptingTaskHandler(resolveEncryptedTopic(logicalTopic), handler);
    }

    private <T> TaskHandler<byte[]> decryptingTaskHandler(SpecResolver.TopicDescriptor<T> desc, TaskHandler<T> handler) {
        Objects.requireNonNull(handler, "handler");
        PayloadCodec<T> codec = resolveCodec(desc.payloadType());
        return wireTask -> switch (open(desc.name(), codec, wireTask)) {
            case Opening.Rejected<T>(Decision rejection) -> rejection;
            case Opening.Opened<T>(DecryptedTask<T> decrypted) ->
                handleOne(task -> handler.handle(new DecryptedView<>(task)), decrypted);
        };
    }

    /**
     * Payload codecs that encrypt with {@code subjectId}'s key: each value is encoded by the inner codecs and then
     * sealed in the same AES-256-GCM envelope as task payloads, bound to {@code context} as associated data (use a
     * value that names where the bytes are stored, such as {@code "invoice_draft:" + task.id()}, so a ciphertext
     * cannot be moved to another row). Decoding needs the same subject and context. Once the subject is
     * {@linkplain KeyProvider#shred(String) shredded}, encoding and decoding throw {@link SubjectShreddedException}.
     *
     * <p>Use this for task-derived data you store yourself, so crypto-shredding the subject also makes it unreadable.
     */
    public PayloadCodecs sealingCodecs(String subjectId, String context) {
        Objects.requireNonNull(subjectId, "subjectId");
        Objects.requireNonNull(context, "context");
        return type -> {
            PayloadCodec<?> inner = innerCodecs.codecFor(type);
            return inner == null ? null : sealing(inner, subjectId, context);
        };
    }

    private <T> PayloadCodec<T> sealing(PayloadCodec<T> inner, String subjectId, String context) {
        return new PayloadCodec<>() {
            @Override
            public String contentType() {
                return "sealed+" + inner.contentType();
            }

            @Override
            public byte[] encode(T payload) {
                byte[] plain = inner.encode(payload);
                KeyProvider.SubjectKey key = keyProvider.activeKeyFor(subjectId);
                return EnvelopeCrypto.seal(key, subjectId, context, context, "", Map.of(), plain);
            }

            @Override
            public @Nullable T decode(byte[] bytes) {
                EnvelopeCrypto.DecryptedInner opened = EnvelopeCrypto.open(keyProvider, context, context, bytes);
                if (!opened.subjectId().equals(subjectId)) {
                    throw new EnvelopeCrypto.EnvelopeFormatException("Sealed value belongs to a different subject");
                }
                byte[] plain = opened.payload();
                return plain == null ? null : inner.decode(plain);
            }
        };
    }

    private <T> Decision handleOne(DecryptedHandler<T> handler, DecryptedTask<T> task) {
        try {
            return scrubDecision(handler.handle(task));
        } catch (Throwable t) {
            return handlerFailure(t);
        }
    }

    /**
     * Wraps a batch handler with the same decryption, shredded-key handling and error scrubbing as
     * {@link #decryptingHandler}.
     *
     * <p>The handler sees each task with its decrypted, decoded payload, so a batch handler written for a
     * plaintext topic runs unchanged on the encrypted one. A step that needs the subject, the raw
     * identifier or the sensitive headers gets them from {@link #decrypted(Task)}; the task's own
     * {@link Task#identifier()} stays the token stored in Postgres.
     *
     * <p>Tasks that cannot be opened (missing or tampered envelope, shredded subject, undecodable
     * payload) are decided here, exactly as {@link #decryptingHandler} decides them, and never reach
     * the handler. Every decision the handler returns has its error scrubbed and any filtered reason
     * redacted. If the handler
     * throws or returns {@code null}, every task it was given retries with a scrubbed error, and so does a single
     * task it leaves out of the returned map. A plaintext {@link BatchHandler} differs there: the engine counts a
     * task it leaves out as a success.
     */
    public <T> BatchHandler<byte[]> decryptingBatchHandler(Class<? extends EncryptedTopicSpec<T>> logicalTopic, BatchHandler<T> handler) {
        return decryptingBatchHandler(resolveEncryptedTopic(logicalTopic), handler);
    }

    private <T> BatchHandler<byte[]> decryptingBatchHandler(SpecResolver.TopicDescriptor<T> desc, BatchHandler<T> handler) {
        PayloadCodec<T> codec = resolveCodec(desc.payloadType());
        return batch -> {
            Map<Long, Decision> decisions = new LinkedHashMap<>(batch.size());
            List<Task<T>> opened = new ArrayList<>(batch.size());
            for (Task<byte[]> wireTask : batch) {
                switch (open(desc.name(), codec, wireTask)) {
                    case Opening.Opened<T>(DecryptedTask<T> task) -> opened.add(new DecryptedView<>(task));
                    case Opening.Rejected<T>(Decision rejection) -> decisions.put(wireTask.id(), rejection);
                }
            }
            if (opened.isEmpty()) {
                return decisions;
            }
            Map<Long, Decision> handled;
            try {
                handled = Objects.requireNonNull(
                    handler.handle(Collections.unmodifiableList(opened)),
                    "BatchHandler returned null");
            } catch (Throwable t) {
                Decision failure = handlerFailure(t);
                for (Task<T> task : opened) {
                    decisions.put(task.id(), failure);
                }
                return decisions;
            }
            // Only tasks the handler was given. The engine would commit one that is left out as a success.
            for (Task<T> task : opened) {
                Decision decision = handled.get(task.id());
                decisions.put(task.id(), decision != null
                    ? scrubDecision(decision)
                    : Decision.retry(new RedactedException("Batch handler returned no decision for this task")));
            }
            return decisions;
        };
    }

    /**
     * The decrypted envelope behind a task that {@link #decryptingBatchHandler} or {@link #decryptingTaskHandler}
     * handed to its handler:
     * the subject, the raw identifier, the decoded payload and the sensitive headers.
     *
     * @throws IllegalArgumentException if the task did not come from {@link #decryptingBatchHandler} or
     *     {@link #decryptingTaskHandler}
     */
    public static <T> DecryptedTask<T> decrypted(Task<T> task) {
        if (task instanceof DecryptedView<T> view) {
            return view.decrypted;
        }
        throw new IllegalArgumentException(
            "Task " + task.id() + " was not delivered by VardeCrypto.decryptingBatchHandler or decryptingTaskHandler");
    }

    /** Decrypts and decodes one wire task, or decides it when that is impossible. */
    private <T> Opening<T> open(String topicName, PayloadCodec<T> codec, Task<byte[]> wireTask) {
        byte[] envelope = wireTask.payload();
        if (envelope == null) {
            return new Opening.Rejected<>(Decision.deadLetter(new RedactedException("Missing encrypted envelope")));
        }
        EnvelopeCrypto.DecryptedInner inner;
        try {
            inner = EnvelopeCrypto.open(keyProvider, topicName, wireTask.identifier(), envelope);
        } catch (SubjectShreddedException e) {
            return new Opening.Rejected<>(switch (onShredded) {
                case CANCEL -> Decision.cancelled();
                case DEAD_LETTER -> Decision.deadLetter(new RedactedException("Subject key shredded"));
            });
        } catch (Throwable t) {
            rethrowIfFatal(t);
            if (isPermanentCryptoError(t)) {
                return new Opening.Rejected<>(Decision.deadLetter(scrub(t)));
            }
            // KeyProvider / DB / KMS failure: retry with a scrubbed error instead of dead-lettering
            return new Opening.Rejected<>(Decision.retry(scrub(t)));
        }

        // M-1: Scrub decode failures too (e.g., Jackson errors echoing offending PII values)
        T decoded;
        try {
            decoded = inner.payload() != null ? codec.decode(inner.payload()) : null;
        } catch (Throwable t) {
            rethrowIfFatal(t);
            return new Opening.Rejected<>(Decision.deadLetter(scrub(t)));
        }
        return new Opening.Opened<>(new DecryptedTask<>(
            wireTask,
            inner.subjectId(),
            inner.rawIdentifier(),
            decoded,
            inner.sensitiveHeaders()
        ));
    }

    private Decision handlerFailure(Throwable t) {
        rethrowIfFatal(t);
        if (t instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
        return Decision.retry(scrub(t));
    }

    /** Applies the configured scrubber, falling back to the default if it fails or returns {@code null}. */
    private Throwable scrub(Throwable t) {
        try {
            Throwable scrubbed = errorScrubber.apply(t);
            if (scrubbed != null) {
                return scrubbed;
            }
        } catch (RuntimeException ignored) {
            // A failing custom scrubber must not leak the original error or lose the decision
        }
        return defaultScrub(t);
    }

    private static void rethrowIfFatal(Throwable t) {
        if (isFatalError(t)) {
            throw (Error) t;
        }
    }

    private sealed interface Opening<T> {
        record Opened<T>(DecryptedTask<T> task) implements Opening<T> {}

        record Rejected<T>(Decision decision) implements Opening<T> {}
    }

    /**
     * An envelope that is malformed or fails authentication, or key material that cannot be decrypted,
     * will never open on a retry. Anything else from the {@link KeyProvider} (SQL, KMS, network, or a
     * misconfigured provider) may succeed once the cause is fixed, so it retries.
     */
    private static boolean isPermanentCryptoError(Throwable t) {
        if (t instanceof EnvelopeCrypto.EnvelopeFormatException) {
            return true;
        }
        Throwable cur = t;
        for (int depth = 0; cur != null && depth < 16; depth++, cur = cur.getCause()) {
            if (cur instanceof GeneralSecurityException) {
                return true;
            }
        }
        return false;
    }

    private Decision scrubDecision(Decision decision) {
        return switch (decision) {
            case Decision.Retry r -> new Decision.Retry(scrub(r.cause()), r.retryAfter(), r.counted());
            case Decision.DeadLetter dl -> Decision.deadLetter(scrub(dl.cause()));
            // Filtered, suspend, and success-detail text lands in Postgres and may contain payload data
            case Decision.Filtered _ -> Decision.filtered(REDACTED_REASON);
            case Decision.Suspend s -> s.reason() != null ? Decision.suspend(REDACTED_REASON) : s;
            case Decision.Success s -> s.detail() != null ? Decision.success(REDACTED_REASON) : s;
            case Decision.Cancelled _, Decision.Later _ -> decision;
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

    /**
     * The task a batch handler sees: the wire task with its decrypted, decoded payload. Everything
     * else, including completion hooks and child pushes, goes to the wire task.
     */
    private static final class DecryptedView<T> extends ForwardingTask<T> {
        private final DecryptedTask<T> decrypted;
        private final Task<byte[]> wire;

        DecryptedView(DecryptedTask<T> decrypted) {
            this.decrypted = decrypted;
            this.wire = decrypted.wireTask();
        }

        @Override
        protected Task<?> delegate() {
            return wire;
        }

        @Override
        public @Nullable T payload() {
            return decrypted.payload();
        }

        /** Names the task only; the decrypted subject, identifier and payload stay out of logs. */
        @Override
        public String toString() {
            return "DecryptedTask[id=" + id() + ", topic=" + topic() + "]";
        }
    }

    /** Marker exception carrying only scrubbed non-PII diagnostic text. */
    public static final class RedactedException extends RuntimeException {
        public RedactedException(String safeMessage) {
            super(safeMessage, null, true, false);
        }
    }
}
