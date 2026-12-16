package io.github.khopland.varde;

import java.time.Duration;
import java.time.Year;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Pattern;

import io.github.khopland.varde.engine.TopicFamilySync;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * First-class handle for a dynamic family of typed Varde topics keyed by {@code K} (for example,
 * per-{@link Year}, per-tenant, or per-configuration-key topics).
 *
 * <p>Configure the handle fluently before binding a handler:
 * <ul>
 *   <li>{@link #keyCodec(Function, Function)} for custom key types (built-in support for
 *       {@link String}, {@link Year}, {@link Integer}, {@link Long}, and {@link Enum} types)</li>
 *   <li>{@link #naming(Function)} to customize topic names (defaults to {@code <family>-<key>})</li>
 *   <li>{@link #options(TopicOptions)} / {@link #options(Function)} for per-key worker tuning</li>
 *   <li>{@link #keys(Collection)} / {@link #keys(Object[])} for static initial keys</li>
 * </ul>
 *
 * <p>Use {@link #at(Object)} to obtain a standard {@link Topic} handle for pushing to a specific
 * key (with full {@link TopicScope} task-to-task chaining support). Bind handlers separately with
 * {@link #handle(FamilyTaskHandler)}, {@link #handleKey(FamilyKeyHandler)}, or
 * {@link #handleBatch(FamilyBatchTaskHandler)}. Runtime {@link #activate(Object)} and
 * {@link #deactivate(Object)} persist state in {@code varde.topic_family_key} and broadcast
 * {@code NOTIFY} events so all cluster nodes mount or drain workers automatically.
 *
 * @param <K> family key type
 * @param <T> task payload type
 */
public final class TopicFamily<K, T> {

    private static final Logger log = LoggerFactory.getLogger(TopicFamily.class);
    private static final Pattern SAFE_TOPIC_NAME = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$");

    private final Varde varde;
    private final String familyName;
    private final Class<K> keyType;
    private final TypeRef<T> payloadType;

    private final ReentrantLock syncLock = new ReentrantLock();
    private final Set<K> initialKeys = new LinkedHashSet<>();
    private final Set<K> activeKeys = new LinkedHashSet<>();
    private final Map<K, String> mountedTopics = new LinkedHashMap<>();
    private final List<Consumer<Set<K>>> changeListeners = new CopyOnWriteArrayList<>();

    private volatile @Nullable Function<K, String> keyEncoder;
    private volatile @Nullable Function<String, K> keyDecoder;
    private volatile @Nullable Function<K, String> topicNaming;
    private volatile Function<K, TopicOptions> optionsProvider = _ -> TopicOptions.defaults();
    private volatile Set<K> activeKeysSnapshot = Set.of();
    private volatile Set<String> activeKeyStringsSnapshot = Set.of();

    private boolean bound;
    private boolean initialKeysSeeded;
    private @Nullable Function<K, Varde.TopicRegistration<T>> registrationFactory;

    TopicFamily(Varde varde, String familyName, Class<K> keyType, TypeRef<T> payloadType) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.familyName = requireNonBlank("familyName", familyName);
        this.keyType = Objects.requireNonNull(keyType, "keyType");
        this.payloadType = Objects.requireNonNull(payloadType, "payloadType");
        initDefaultCodec(keyType);
    }

    /** Single-task handler for a topic family, receiving both the family key and the task. */
    @FunctionalInterface
    public interface FamilyTaskHandler<K, T> {
        Decision handle(K key, Task<T> task) throws Exception;
    }

    /** Batch handler for a topic family, receiving both the family key and the claimed task batch. */
    @FunctionalInterface
    public interface FamilyBatchTaskHandler<K, T> {
        Map<Long, Decision> handle(K key, List<Task<T>> tasks) throws Exception;
    }

    // -----------------------------------------------------------------------
    // Accessors
    // -----------------------------------------------------------------------

    public String name() {
        return familyName;
    }

    public Class<K> keyType() {
        return keyType;
    }

    public TypeRef<T> payloadType() {
        return payloadType;
    }

    public Varde varde() {
        return varde;
    }

    /** Returns the validated topic name for {@code key}. */
    public String topicName(K key) {
        Objects.requireNonNull(key, "key");
        Function<K, String> naming = this.topicNaming;
        String name = naming != null ? naming.apply(key) : familyName + "-" + encodeKey(key);
        return validateTopicName(name);
    }

    /** Returns a {@link TopicRef} for {@code key}. */
    public TopicRef<T> ref(K key) {
        return TopicRef.of(topicName(key), payloadType);
    }

    /**
     * Returns a standard {@link Topic} handle for {@code key}, supporting all single-topic push
     * operations and {@link TopicScope} task-to-task chaining.
     */
    public Topic<T> at(K key) {
        Objects.requireNonNull(key, "key");
        return new Topic<>(varde, ref(key), optionsFor(key));
    }

    /** Returns an immutable snapshot of the currently active keys in this family. */
    public Set<K> activeKeys() {
        return activeKeysSnapshot;
    }

    /** Returns an immutable snapshot of the encoded string forms of currently active keys. */
    public Set<String> activeKeyStrings() {
        return activeKeyStringsSnapshot;
    }

    TopicOptions optionsFor(K key) {
        TopicOptions opts = optionsProvider.apply(Objects.requireNonNull(key, "key"));
        return Objects.requireNonNull(opts, "optionsProvider returned null for key " + key);
    }

    // -----------------------------------------------------------------------
    // Fluent configuration (before binding)
    // -----------------------------------------------------------------------

    /** Configures custom key encoding/decoding for {@code K}. Must be called before binding. */
    public TopicFamily<K, T> keyCodec(Function<K, String> encoder, Function<String, K> decoder) {
        Objects.requireNonNull(encoder, "encoder");
        Objects.requireNonNull(decoder, "decoder");
        syncLock.lock();
        try {
            requireNotBound("keyCodec");
            this.keyEncoder = encoder;
            this.keyDecoder = decoder;
            if (!activeKeys.isEmpty()) {
                refreshSnapshotsLocked();
            }
        } finally {
            syncLock.unlock();
        }
        return this;
    }

    /** Configures custom topic naming for each key. Must be called before binding. */
    public TopicFamily<K, T> naming(Function<K, String> topicNaming) {
        Objects.requireNonNull(topicNaming, "topicNaming");
        syncLock.lock();
        try {
            requireNotBound("naming");
            this.topicNaming = topicNaming;
        } finally {
            syncLock.unlock();
        }
        return this;
    }

    /** Configures uniform {@link TopicOptions} for all keys in this family. Must be called before binding. */
    public TopicFamily<K, T> options(TopicOptions options) {
        Objects.requireNonNull(options, "options");
        return options(_ -> options);
    }

    /** Configures per-key {@link TopicOptions} for this family. Must be called before binding. */
    public TopicFamily<K, T> options(Function<K, TopicOptions> optionsProvider) {
        Objects.requireNonNull(optionsProvider, "optionsProvider");
        syncLock.lock();
        try {
            requireNotBound("options");
            this.optionsProvider = optionsProvider;
        } finally {
            syncLock.unlock();
        }
        return this;
    }

    /** Adds static initial keys to this family. Must be called before binding. */
    public TopicFamily<K, T> keys(Collection<K> keys) {
        Objects.requireNonNull(keys, "keys");
        List<K> copy = new ArrayList<>(keys.size());
        for (K key : keys) {
            copy.add(Objects.requireNonNull(key, "key"));
        }
        syncLock.lock();
        try {
            requireNotBound("keys");
            for (K key : copy) {
                encodeKey(key);
                topicName(key);
                initialKeys.add(key);
                activeKeys.add(key);
            }
            refreshSnapshotsLocked();
        } finally {
            syncLock.unlock();
        }
        return this;
    }

    /** Adds static initial keys to this family. Must be called before binding. */
    @SafeVarargs
    @SuppressWarnings("varargs")
    public final TopicFamily<K, T> keys(K... keys) {
        Objects.requireNonNull(keys, "keys");
        return keys(Arrays.asList(keys));
    }

    // -----------------------------------------------------------------------
    // Handler binding
    // -----------------------------------------------------------------------

    /** Binds a single-task handler for every active key in this family. */
    public VardeBinding handle(FamilyTaskHandler<K, T> handler) {
        Objects.requireNonNull(handler, "handler");
        return bind(key -> Varde.TopicRegistration.of(
            ref(key),
            optionsFor(key),
            task -> handler.handle(key, task)
        ));
    }

    /** Binds a batch handler for every active key in this family. */
    public VardeBinding handleBatch(FamilyBatchTaskHandler<K, T> handler) {
        Objects.requireNonNull(handler, "handler");
        return bind(key -> Varde.TopicRegistration.batch(
            ref(key),
            optionsFor(key),
            tasks -> handler.handle(key, tasks)
        ));
    }

    /** Key-only handler for a topic family receiving the family key and task identifier. */
    @FunctionalInterface
    public interface FamilyKeyHandler<K> {
        Decision handle(K key, String identifier) throws Exception;
    }

    /** Binds a key-only single-task handler for every active key in this family. */
    public VardeBinding handleKey(FamilyKeyHandler<K> handler) {
        Objects.requireNonNull(handler, "handler");
        return bind(key -> Varde.TopicRegistration.of(
            ref(key),
            optionsFor(key),
            task -> handler.handle(key, task.identifier())
        ));
    }

    // -----------------------------------------------------------------------
    // Runtime activation, deactivation, and change notifications
    // -----------------------------------------------------------------------

    /**
     * Activates {@code key} in this family: persists it in {@code varde.topic_family_key},
     * broadcasts a cluster {@code NOTIFY} event, and mounts the local worker (if bound).
     * Idempotent if already active.
     *
     * @return {@code true} if the key transitioned from inactive to active
     */
    public boolean activate(K key) {
        Objects.requireNonNull(key, "key");
        String encoded = encodeKey(key);
        topicName(key);

        boolean dbChanged = false;
        boolean localChanged;
        @Nullable Set<K> notifySnapshot = null;

        syncLock.lock();
        try {
            if (varde instanceof VardeEngine engine && engine.isLifecycleActive()) {
                dbChanged = engine.activateFamilyKey(familyName, encoded);
            } else {
                initialKeys.add(key);
            }
            localChanged = activeKeys.add(key);
            if (bound) {
                mountKeyLocked(key);
            }
            if (localChanged) {
                notifySnapshot = refreshSnapshotsLocked();
            }
        } finally {
            syncLock.unlock();
        }

        if (dbChanged && varde instanceof VardeEngine engine && engine.isLifecycleActive()) {
            engine.notifyFamilyChange(TopicFamilySync.Action.ACTIVATE, familyName, encoded);
        }
        if (notifySnapshot != null) {
            notifyChangeListeners(notifySnapshot);
        }
        return dbChanged || localChanged;
    }

    /**
     * Deactivates {@code key} in this family: marks it inactive in {@code varde.topic_family_key},
     * broadcasts a cluster {@code NOTIFY} event, and gracefully drains and unmounts the local
     * worker (if bound). Idempotent if already inactive.
     *
     * @return {@code true} if an active key was deactivated
     */
    public boolean deactivate(K key) {
        return deactivateInternal(key, null);
    }

    /**
     * Deactivates {@code key} in this family using an explicit local worker {@code drainTimeout}.
     *
     * @return {@code true} if an active key was deactivated
     */
    public boolean deactivate(K key, Duration drainTimeout) {
        Objects.requireNonNull(drainTimeout, "drainTimeout");
        return deactivateInternal(key, drainTimeout);
    }

    /**
     * Registers a listener invoked whenever this family's active key set changes (via local
     * {@link #activate}/{@link #deactivate}, peer {@code NOTIFY}, or reconciliation).
     *
     * @return an idempotent handle that unregisters the listener when closed
     */
    public AutoCloseable onActiveKeysChanged(Consumer<Set<K>> listener) {
        Objects.requireNonNull(listener, "listener");
        changeListeners.add(listener);
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                changeListeners.remove(listener);
            }
        };
    }

    // -----------------------------------------------------------------------
    // Internal lifecycle & cluster sync
    // -----------------------------------------------------------------------

    private VardeBinding bind(Function<K, Varde.TopicRegistration<T>> factory) {
        requireEncoder();
        requireDecoder();

        Consumer<TopicFamilySync.Notification> peerListener = this::onPeerNotification;
        Runnable reconcileHook = this::reconcileIfRunning;

        @Nullable Set<K> notifySnapshot = null;

        syncLock.lock();
        try {
            if (bound) {
                throw new IllegalStateException("TopicFamily '" + familyName + "' is already bound");
            }
            bound = true;
            registrationFactory = factory;

            if (varde instanceof VardeEngine engine) {
                engine.addFamilyListener(peerListener);
                engine.addFamilyReconnectListener(reconcileHook);
                engine.addFamilyStartListener(reconcileHook);
                try {
                    if (engine.isLifecycleActive()) {
                        notifySnapshot = reconcileLocked(engine);
                    } else {
                        for (K key : activeKeys) {
                            mountKeyLocked(key);
                        }
                    }
                } catch (RuntimeException | Error t) {
                    engine.removeFamilyListener(peerListener);
                    engine.removeFamilyReconnectListener(reconcileHook);
                    engine.removeFamilyStartListener(reconcileHook);
                    bound = false;
                    registrationFactory = null;
                    unmountAllQuietlyLocked();
                    throw t;
                }
            } else {
                for (K key : activeKeys) {
                    mountKeyLocked(key);
                }
            }
        } finally {
            syncLock.unlock();
        }

        if (notifySnapshot != null) {
            notifyChangeListeners(notifySnapshot);
        }

        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            unbind(peerListener, reconcileHook);
        };
    }

    private void unbind(
        Consumer<TopicFamilySync.Notification> peerListener,
        Runnable reconcileHook
    ) {
        RuntimeException failure = null;
        syncLock.lock();
        try {
            if (varde instanceof VardeEngine engine) {
                engine.removeFamilyListener(peerListener);
                engine.removeFamilyReconnectListener(reconcileHook);
                engine.removeFamilyStartListener(reconcileHook);
            }
            bound = false;
            registrationFactory = null;

            List<Map.Entry<K, String>> toUnmount = new ArrayList<>(mountedTopics.entrySet());
            mountedTopics.clear();
            for (int i = toUnmount.size() - 1; i >= 0; i--) {
                String topicName = toUnmount.get(i).getValue();
                try {
                    varde.unmountTopic(topicName);
                } catch (RuntimeException e) {
                    if (failure == null) {
                        failure = e;
                    } else {
                        failure.addSuppressed(e);
                    }
                }
            }
        } finally {
            syncLock.unlock();
        }
        if (failure != null) {
            throw failure;
        }
    }

    private boolean deactivateInternal(K key, @Nullable Duration drainTimeout) {
        Objects.requireNonNull(key, "key");
        String encoded = encodeKey(key);

        boolean dbChanged = false;
        boolean localChanged;
        @Nullable Set<K> notifySnapshot = null;

        syncLock.lock();
        try {
            if (varde instanceof VardeEngine engine && engine.isLifecycleActive()) {
                dbChanged = engine.deactivateFamilyKey(familyName, encoded);
            } else {
                initialKeys.remove(key);
            }
            localChanged = activeKeys.remove(key);
            if (bound) {
                unmountKeyLocked(key, drainTimeout);
            }
            if (localChanged) {
                notifySnapshot = refreshSnapshotsLocked();
            }
        } finally {
            syncLock.unlock();
        }

        if (dbChanged && varde instanceof VardeEngine engine && engine.isLifecycleActive()) {
            engine.notifyFamilyChange(TopicFamilySync.Action.DEACTIVATE, familyName, encoded);
        }
        if (notifySnapshot != null) {
            notifyChangeListeners(notifySnapshot);
        }
        return dbChanged || localChanged;
    }

    private void onPeerNotification(TopicFamilySync.Notification note) {
        if (!familyName.equals(note.familyName())) {
            return;
        }
        K key = decodeKeyOrNull(note.keyValue());
        if (key == null) {
            return;
        }

        @Nullable Set<K> notifySnapshot = null;
        syncLock.lock();
        try {
            if (!bound) {
                return;
            }
            if (note.action() == TopicFamilySync.Action.ACTIVATE) {
                boolean changed = activeKeys.add(key);
                mountKeyLocked(key);
                if (changed) {
                    notifySnapshot = refreshSnapshotsLocked();
                }
            } else {
                boolean changed = activeKeys.remove(key);
                unmountKeyLocked(key, null);
                if (changed) {
                    notifySnapshot = refreshSnapshotsLocked();
                }
            }
        } finally {
            syncLock.unlock();
        }

        if (notifySnapshot != null) {
            notifyChangeListeners(notifySnapshot);
        }
    }

    private void reconcileIfRunning() {
        if (!(varde instanceof VardeEngine engine) || !engine.isLifecycleActive()) {
            return;
        }
        @Nullable Set<K> notifySnapshot;
        syncLock.lock();
        try {
            if (!bound || !engine.isLifecycleActive()) {
                return;
            }
            notifySnapshot = reconcileLocked(engine);
        } finally {
            syncLock.unlock();
        }
        if (notifySnapshot != null) {
            notifyChangeListeners(notifySnapshot);
        }
    }

    private @Nullable Set<K> reconcileLocked(VardeEngine engine) {
        if (!initialKeysSeeded) {
            if (!initialKeys.isEmpty()) {
                List<String> encodedInitial = new ArrayList<>(initialKeys.size());
                for (K key : initialKeys) {
                    encodedInitial.add(encodeKey(key));
                }
                engine.seedFamilyKeys(familyName, encodedInitial);
            }
            initialKeysSeeded = true;
        }

        Set<String> dbKeyStrings = engine.listActiveFamilyKeys(familyName);
        Set<K> dbKeys = new LinkedHashSet<>(dbKeyStrings.size());
        for (String encoded : dbKeyStrings) {
            K decoded = decodeKeyOrNull(encoded);
            if (decoded != null) {
                dbKeys.add(decoded);
            }
        }

        // Unmount any locally mounted key no longer active in DB
        List<K> toUnmount = new ArrayList<>();
        for (K mounted : mountedTopics.keySet()) {
            if (!dbKeys.contains(mounted)) {
                toUnmount.add(mounted);
            }
        }
        for (K key : toUnmount) {
            unmountKeyLocked(key, null);
        }

        // Mount any DB-active key not yet mounted locally
        for (K key : dbKeys) {
            mountKeyLocked(key);
        }

        if (!activeKeys.equals(dbKeys)) {
            activeKeys.clear();
            activeKeys.addAll(dbKeys);
            return refreshSnapshotsLocked();
        }
        return null;
    }

    private void mountKeyLocked(K key) {
        Function<K, Varde.TopicRegistration<T>> factory = registrationFactory;
        if (factory == null || mountedTopics.containsKey(key)) {
            return;
        }
        Varde.TopicRegistration<T> reg = Objects.requireNonNull(factory.apply(key), "registration");
        varde.mountTopic(reg);
        mountedTopics.put(key, reg.ref().name());
    }

    private void unmountKeyLocked(K key, @Nullable Duration drainTimeout) {
        String topicName = mountedTopics.remove(key);
        if (topicName == null) {
            return;
        }
        if (drainTimeout != null) {
            varde.unmountTopic(topicName, drainTimeout);
        } else {
            varde.unmountTopic(topicName);
        }
    }

    private void unmountAllQuietlyLocked() {
        List<String> names = new ArrayList<>(mountedTopics.values());
        mountedTopics.clear();
        for (int i = names.size() - 1; i >= 0; i--) {
            try {
                varde.unmountTopic(names.get(i));
            } catch (RuntimeException e) {
                log.warn("Failed to unmount topic '{}' during TopicFamily rollback: {}", names.get(i), e.getMessage());
            }
        }
    }

    private Set<K> refreshSnapshotsLocked() {
        if (activeKeys.isEmpty()) {
            activeKeysSnapshot = Set.of();
            activeKeyStringsSnapshot = Set.of();
            return Set.of();
        }
        Set<K> keyCopy = Collections.unmodifiableSet(new LinkedHashSet<>(activeKeys));
        Set<String> stringCopy = new LinkedHashSet<>(activeKeys.size());
        for (K key : activeKeys) {
            stringCopy.add(encodeKey(key));
        }
        activeKeysSnapshot = keyCopy;
        activeKeyStringsSnapshot = Collections.unmodifiableSet(stringCopy);
        return keyCopy;
    }

    private void notifyChangeListeners(Set<K> snapshot) {
        for (Consumer<Set<K>> listener : changeListeners) {
            try {
                listener.accept(snapshot);
            } catch (RuntimeException e) {
                log.warn("TopicFamily '{}' activeKeys change listener failed: {}", familyName, e.getMessage());
            }
        }
    }

    private void requireNotBound(String method) {
        if (bound) {
            throw new IllegalStateException(
                "Cannot configure " + method + "(...) on TopicFamily '" + familyName + "' after binding");
        }
    }

    private String encodeKey(K key) {
        String encoded = requireEncoder().apply(Objects.requireNonNull(key, "key"));
        return requireNonBlank("encoded key for " + key, encoded);
    }

    private @Nullable K decodeKeyOrNull(String encoded) {
        try {
            K decoded = requireDecoder().apply(encoded);
            if (decoded == null) {
                log.warn("TopicFamily '{}' key decoder returned null for '{}'", familyName, encoded);
            }
            return decoded;
        } catch (RuntimeException e) {
            log.warn("TopicFamily '{}' failed to decode key '{}': {}", familyName, encoded, e.getMessage());
            return null;
        }
    }

    private Function<K, String> requireEncoder() {
        Function<K, String> enc = this.keyEncoder;
        if (enc == null) {
            throw new IllegalStateException(
                "No built-in key codec for " + keyType.getName()
                    + " on TopicFamily '" + familyName + "'; configure .keyCodec(encoder, decoder)");
        }
        return enc;
    }

    private Function<String, K> requireDecoder() {
        Function<String, K> dec = this.keyDecoder;
        if (dec == null) {
            throw new IllegalStateException(
                "No built-in key codec for " + keyType.getName()
                    + " on TopicFamily '" + familyName + "'; configure .keyCodec(encoder, decoder)");
        }
        return dec;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void initDefaultCodec(Class<K> type) {
        if (type == String.class) {
            this.keyEncoder = k -> (String) k;
            this.keyDecoder = s -> (K) s;
        } else if (type == Year.class) {
            this.keyEncoder = k -> ((Year) k).toString();
            this.keyDecoder = s -> (K) Year.parse(s);
        } else if (type == Integer.class) {
            this.keyEncoder = Object::toString;
            this.keyDecoder = s -> (K) Integer.valueOf(s);
        } else if (type == Long.class) {
            this.keyEncoder = Object::toString;
            this.keyDecoder = s -> (K) Long.valueOf(s);
        } else if (type.isEnum()) {
            Class<? extends Enum> enumType = (Class<? extends Enum>) type;
            this.keyEncoder = k -> ((Enum<?>) k).name();
            this.keyDecoder = s -> (K) Enum.valueOf(enumType, s);
        }
    }

    private static String validateTopicName(@Nullable String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Topic name must not be null or blank");
        }
        if (!SAFE_TOPIC_NAME.matcher(name).matches()) {
            throw new IllegalArgumentException(
                "Invalid topic name '" + name + "': must start with an alphanumeric character and contain only "
                    + "[A-Za-z0-9._:/-] (max 200 chars)");
        }
        return name;
    }

    private static String requireNonBlank(String label, @Nullable String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(label + " must not be null or blank");
        }
        return value;
    }

    @Override
    public String toString() {
        return "TopicFamily[" + familyName + ", key=" + keyType.getSimpleName() + "]";
    }
}
