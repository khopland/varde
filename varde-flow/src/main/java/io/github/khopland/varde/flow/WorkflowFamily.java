package io.github.khopland.varde.flow;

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

import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeBinding;
import io.github.khopland.varde.engine.TopicFamilySync;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * First-class handle for a dynamic family of typed Varde workflows keyed by {@code K} (for example,
 * per-{@link Year}, per-tenant, or per-configuration-key workflows).
 *
 * <p>Mirrors {@link io.github.khopland.varde.TopicFamily}:
 * <ul>
 *   <li>{@link #keyCodec(Function, Function)} for custom key types (built-in support for
 *       {@link String}, {@link Year}, {@link Integer}, {@link Long}, and {@link Enum} types)</li>
 *   <li>{@link #naming(Function)} to customize workflow names (defaults to {@code <family>-<key>})</li>
 *   <li>{@link #options(WorkflowOptions)} / {@link #options(Function)} for per-key tuning</li>
 *   <li>{@link #keys(Collection)} / {@link #keys(Object[])} for static initial keys</li>
 * </ul>
 *
 * <p>Use {@link #at(Object)} to obtain a standard {@link Workflow} handle for starting, signaling,
 * querying, or cancelling runs for a specific key (with full {@link io.github.khopland.varde.TopicScope}
 * bridging). Bind handlers separately with {@link #handle(FamilyWorkflowHandler)}. Runtime
 * {@link #activate(Object)} and {@link #deactivate(Object)} persist state in
 * {@code varde.topic_family_key} (namespaced under {@code flow.<family>}) and broadcast
 * {@code NOTIFY} events so all cluster nodes mount or drain workflow drivers automatically.
 *
 * @param <K> family key type
 * @param <I> workflow input type
 * @param <O> workflow output type ({@link Void} for workflows without a result)
 */
public final class WorkflowFamily<K, I, O> {

    private static final Logger log = LoggerFactory.getLogger(WorkflowFamily.class);
    private static final Pattern SAFE_WORKFLOW_NAME = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._:/-]{0,190}$");

    private final VardeFlows flows;
    private final String familyName;
    private final String syncFamilyName;
    private final Class<K> keyType;
    private final TypeRef<I> inputType;
    private final TypeRef<O> outputType;

    private final ReentrantLock syncLock = new ReentrantLock();
    private final Set<K> initialKeys = new LinkedHashSet<>();
    private final Set<K> activeKeys = new LinkedHashSet<>();
    private final Map<K, String> mountedWorkflows = new LinkedHashMap<>();
    private final List<Consumer<Set<K>>> changeListeners = new CopyOnWriteArrayList<>();

    private volatile @Nullable Function<K, String> keyEncoder;
    private volatile @Nullable Function<String, K> keyDecoder;
    private volatile @Nullable Function<K, String> workflowNaming;
    private volatile Function<K, WorkflowOptions> optionsProvider = _ -> WorkflowOptions.defaults();
    private volatile Set<K> activeKeysSnapshot = Set.of();
    private volatile Set<String> activeKeyStringsSnapshot = Set.of();

    private boolean bound;
    private boolean initialKeysSeeded;
    private @Nullable FamilyWorkflowHandler<K, I, O> boundHandler;
    private @Nullable VardeEngine attachedEngine;

    WorkflowFamily(VardeFlows flows, String familyName, Class<K> keyType, TypeRef<I> inputType, TypeRef<O> outputType) {
        this.flows = Objects.requireNonNull(flows, "flows");
        this.familyName = requireNonBlank("familyName", familyName);
        this.syncFamilyName = WorkflowDefinition.TOPIC_PREFIX + this.familyName;
        this.keyType = Objects.requireNonNull(keyType, "keyType");
        this.inputType = Objects.requireNonNull(inputType, "inputType");
        this.outputType = Objects.requireNonNull(outputType, "outputType");
        initDefaultCodec(keyType);
    }

    /** Workflow handler for a workflow family, receiving the family key, {@link Flow}, and input. */
    @FunctionalInterface
    public interface FamilyWorkflowHandler<K, I, O> {
        @Nullable O run(K key, Flow flow, I input) throws Exception;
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

    public TypeRef<I> inputType() {
        return inputType;
    }

    public TypeRef<O> outputType() {
        return outputType;
    }

    public VardeFlows flows() {
        return flows;
    }

    /** Returns the validated workflow name for {@code key}. */
    public String workflowName(K key) {
        Objects.requireNonNull(key, "key");
        Function<K, String> naming = this.workflowNaming;
        String name = naming != null ? naming.apply(key) : familyName + "-" + encodeKey(key);
        return validateWorkflowName(name);
    }

    /** Returns a {@link WorkflowRef} for {@code key}. */
    public WorkflowRef<I, O> ref(K key) {
        return WorkflowRef.of(workflowName(key), inputType, outputType);
    }

    /**
     * Returns a standard {@link Workflow} handle for {@code key}, supporting all single-workflow
     * operations and {@link io.github.khopland.varde.TopicScope} bridging.
     */
    public Workflow<I, O> at(K key) {
        Objects.requireNonNull(key, "key");
        return new Workflow<>(flows, ref(key), optionsFor(key));
    }

    /** Returns an immutable snapshot of the currently active keys in this family. */
    public Set<K> activeKeys() {
        return activeKeysSnapshot;
    }

    /** Returns an immutable snapshot of the encoded string forms of currently active keys. */
    public Set<String> activeKeyStrings() {
        return activeKeyStringsSnapshot;
    }

    WorkflowOptions optionsFor(K key) {
        WorkflowOptions opts = optionsProvider.apply(Objects.requireNonNull(key, "key"));
        return Objects.requireNonNull(opts, "optionsProvider returned null for key " + key);
    }

    // -----------------------------------------------------------------------
    // Fluent configuration (before binding)
    // -----------------------------------------------------------------------

    /** Configures custom key encoding/decoding for {@code K}. Must be called before binding. */
    public WorkflowFamily<K, I, O> keyCodec(Function<K, String> encoder, Function<String, K> decoder) {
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

    /** Configures custom workflow naming for each key. Must be called before binding. */
    public WorkflowFamily<K, I, O> naming(Function<K, String> workflowNaming) {
        Objects.requireNonNull(workflowNaming, "workflowNaming");
        syncLock.lock();
        try {
            requireNotBound("naming");
            this.workflowNaming = workflowNaming;
        } finally {
            syncLock.unlock();
        }
        return this;
    }

    /** Configures uniform {@link WorkflowOptions} for all keys in this family. Must be called before binding. */
    public WorkflowFamily<K, I, O> options(WorkflowOptions options) {
        Objects.requireNonNull(options, "options");
        return options(_ -> options);
    }

    /** Configures per-key {@link WorkflowOptions} for this family. Must be called before binding. */
    public WorkflowFamily<K, I, O> options(Function<K, WorkflowOptions> optionsProvider) {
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
    public WorkflowFamily<K, I, O> keys(Collection<K> keys) {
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
                workflowName(key);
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
    public final WorkflowFamily<K, I, O> keys(K... keys) {
        Objects.requireNonNull(keys, "keys");
        return keys(Arrays.asList(keys));
    }

    // -----------------------------------------------------------------------
    // Handler binding
    // -----------------------------------------------------------------------

    /** Binds a workflow handler for every active key in this family. */
    public VardeBinding handle(FamilyWorkflowHandler<K, I, O> handler) {
        Objects.requireNonNull(handler, "handler");
        requireEncoder();
        requireDecoder();

        Consumer<TopicFamilySync.Notification> peerListener = this::onPeerNotification;
        Runnable reconcileHook = this::reconcileIfRunning;
        Runnable startHook = () -> onFlowsStarted(peerListener, reconcileHook);

        @Nullable Set<K> notifySnapshot = null;

        syncLock.lock();
        try {
            if (bound) {
                throw new IllegalStateException("WorkflowFamily '" + familyName + "' is already bound");
            }
            bound = true;
            boundHandler = handler;

            Varde varde = flows.vardeOrNull();
            if (varde instanceof VardeEngine engine && engine.isLifecycleActive()) {
                attachEngineLocked(engine, peerListener, reconcileHook);
                try {
                    notifySnapshot = reconcileLocked(engine);
                } catch (RuntimeException | Error t) {
                    detachEngineLocked(peerListener, reconcileHook);
                    bound = false;
                    boundHandler = null;
                    unmountAllQuietlyLocked();
                    throw t;
                }
            } else {
                flows.addStartListener(startHook);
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
            unbind(startHook, peerListener, reconcileHook);
        };
    }

    // -----------------------------------------------------------------------
    // Runtime activation, deactivation, and change notifications
    // -----------------------------------------------------------------------

    /**
     * Activates {@code key} in this family: persists it in {@code varde.topic_family_key},
     * broadcasts a cluster {@code NOTIFY} event, and mounts the local workflow driver (if bound).
     * Idempotent if already active.
     *
     * @return {@code true} if the key transitioned from inactive to active
     */
    public boolean activate(K key) {
        Objects.requireNonNull(key, "key");
        String encoded = encodeKey(key);
        workflowName(key);

        boolean dbChanged = false;
        boolean localChanged;
        @Nullable Set<K> notifySnapshot = null;
        @Nullable VardeEngine activeEngine = null;

        syncLock.lock();
        try {
            Varde varde = flows.vardeOrNull();
            if (varde instanceof VardeEngine engine && engine.isLifecycleActive()) {
                activeEngine = engine;
                dbChanged = engine.activateFamilyKey(syncFamilyName, encoded);
            } else {
                initialKeys.add(key);
            }
            localChanged = activeKeys.add(key);
            if (bound && activeEngine != null) {
                mountKeyLocked(key);
            }
            if (localChanged) {
                notifySnapshot = refreshSnapshotsLocked();
            }
        } finally {
            syncLock.unlock();
        }

        if (dbChanged && activeEngine != null) {
            activeEngine.notifyFamilyChange(TopicFamilySync.Action.ACTIVATE, syncFamilyName, encoded);
        }
        if (notifySnapshot != null) {
            notifyChangeListeners(notifySnapshot);
        }
        return dbChanged || localChanged;
    }

    /**
     * Deactivates {@code key} in this family: marks it inactive in {@code varde.topic_family_key},
     * broadcasts a cluster {@code NOTIFY} event, and gracefully drains and unmounts the local
     * workflow driver (if bound). Idempotent if already inactive.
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

    private void onFlowsStarted(
        Consumer<TopicFamilySync.Notification> peerListener,
        Runnable reconcileHook
    ) {
        @Nullable Set<K> notifySnapshot = null;
        syncLock.lock();
        try {
            if (!bound) {
                return;
            }
            Varde varde = flows.vardeOrNull();
            if (varde instanceof VardeEngine engine && engine.isLifecycleActive()) {
                attachEngineLocked(engine, peerListener, reconcileHook);
                notifySnapshot = reconcileLocked(engine);
            } else if (varde != null) {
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
    }

    private void attachEngineLocked(
        VardeEngine engine,
        Consumer<TopicFamilySync.Notification> peerListener,
        Runnable reconcileHook
    ) {
        if (attachedEngine == engine) {
            return;
        }
        engine.addFamilyListener(peerListener);
        engine.addFamilyReconnectListener(reconcileHook);
        attachedEngine = engine;
    }

    private void detachEngineLocked(
        Consumer<TopicFamilySync.Notification> peerListener,
        Runnable reconcileHook
    ) {
        VardeEngine engine = attachedEngine;
        attachedEngine = null;
        if (engine != null) {
            engine.removeFamilyListener(peerListener);
            engine.removeFamilyReconnectListener(reconcileHook);
        }
    }

    private void unbind(
        Runnable startHook,
        Consumer<TopicFamilySync.Notification> peerListener,
        Runnable reconcileHook
    ) {
        flows.removeStartListener(startHook);
        RuntimeException failure = null;
        List<String> toUnmount;
        syncLock.lock();
        try {
            detachEngineLocked(peerListener, reconcileHook);
            bound = false;
            boundHandler = null;
            toUnmount = new ArrayList<>(mountedWorkflows.values());
            mountedWorkflows.clear();
        } finally {
            syncLock.unlock();
        }
        for (int i = toUnmount.size() - 1; i >= 0; i--) {
            try {
                flows.unmountWorkflow(toUnmount.get(i), null);
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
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
        @Nullable VardeEngine activeEngine = null;
        @Nullable String workflowToUnmount = null;

        syncLock.lock();
        try {
            Varde varde = flows.vardeOrNull();
            if (varde instanceof VardeEngine engine && engine.isLifecycleActive()) {
                activeEngine = engine;
                dbChanged = engine.deactivateFamilyKey(syncFamilyName, encoded);
            } else {
                initialKeys.remove(key);
            }
            localChanged = activeKeys.remove(key);
            if (bound) {
                workflowToUnmount = mountedWorkflows.remove(key);
            }
            if (localChanged) {
                notifySnapshot = refreshSnapshotsLocked();
            }
        } finally {
            syncLock.unlock();
        }

        if (workflowToUnmount != null) {
            flows.unmountWorkflow(workflowToUnmount, drainTimeout);
        }
        if (dbChanged && activeEngine != null) {
            activeEngine.notifyFamilyChange(TopicFamilySync.Action.DEACTIVATE, syncFamilyName, encoded);
        }
        if (notifySnapshot != null) {
            notifyChangeListeners(notifySnapshot);
        }
        return dbChanged || localChanged;
    }

    private void onPeerNotification(TopicFamilySync.Notification note) {
        if (!syncFamilyName.equals(note.familyName())) {
            return;
        }
        K key = decodeKeyOrNull(note.keyValue());
        if (key == null) {
            return;
        }

        @Nullable Set<K> notifySnapshot = null;
        @Nullable String workflowToUnmount = null;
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
                workflowToUnmount = mountedWorkflows.remove(key);
                if (changed) {
                    notifySnapshot = refreshSnapshotsLocked();
                }
            }
        } finally {
            syncLock.unlock();
        }

        if (workflowToUnmount != null) {
            flows.unmountWorkflow(workflowToUnmount, null);
        }
        if (notifySnapshot != null) {
            notifyChangeListeners(notifySnapshot);
        }
    }

    private void reconcileIfRunning() {
        Varde varde = flows.vardeOrNull();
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
                engine.seedFamilyKeys(syncFamilyName, encodedInitial);
            }
            initialKeysSeeded = true;
        }

        Set<String> dbKeyStrings = engine.listActiveFamilyKeys(syncFamilyName);
        Set<K> dbKeys = new LinkedHashSet<>(dbKeyStrings.size());
        for (String encoded : dbKeyStrings) {
            K decoded = decodeKeyOrNull(encoded);
            if (decoded != null) {
                dbKeys.add(decoded);
            }
        }

        List<K> toUnmount = new ArrayList<>();
        for (K mounted : mountedWorkflows.keySet()) {
            if (!dbKeys.contains(mounted)) {
                toUnmount.add(mounted);
            }
        }
        for (K key : toUnmount) {
            String wfName = mountedWorkflows.remove(key);
            if (wfName != null) {
                flows.unmountWorkflow(wfName, null);
            }
        }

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
        FamilyWorkflowHandler<K, I, O> handler = boundHandler;
        if (handler == null || mountedWorkflows.containsKey(key)) {
            return;
        }
        WorkflowRef<I, O> keyRef = ref(key);
        WorkflowDefinition<I, O> def = new WorkflowDefinition<>(
            keyRef,
            optionsFor(key),
            (flow, input) -> handler.run(key, flow, input)
        );
        flows.mountWorkflow(def);
        mountedWorkflows.put(key, keyRef.name());
    }

    private void unmountAllQuietlyLocked() {
        List<String> names = new ArrayList<>(mountedWorkflows.values());
        mountedWorkflows.clear();
        for (int i = names.size() - 1; i >= 0; i--) {
            try {
                flows.unmountWorkflow(names.get(i), null);
            } catch (RuntimeException e) {
                log.warn("Failed to unmount workflow '{}' during WorkflowFamily rollback: {}",
                    names.get(i), e.getMessage());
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
                log.warn("WorkflowFamily '{}' activeKeys change listener failed: {}", familyName, e.getMessage());
            }
        }
    }

    private void requireNotBound(String method) {
        if (bound) {
            throw new IllegalStateException(
                "Cannot configure " + method + "(...) on WorkflowFamily '" + familyName + "' after binding");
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
                log.warn("WorkflowFamily '{}' key decoder returned null for '{}'", familyName, encoded);
            }
            return decoded;
        } catch (RuntimeException e) {
            log.warn("WorkflowFamily '{}' failed to decode key '{}': {}", familyName, encoded, e.getMessage());
            return null;
        }
    }

    private Function<K, String> requireEncoder() {
        Function<K, String> enc = this.keyEncoder;
        if (enc == null) {
            throw new IllegalStateException(
                "No built-in key codec for " + keyType.getName()
                    + " on WorkflowFamily '" + familyName + "'; configure .keyCodec(encoder, decoder)");
        }
        return enc;
    }

    private Function<String, K> requireDecoder() {
        Function<String, K> dec = this.keyDecoder;
        if (dec == null) {
            throw new IllegalStateException(
                "No built-in key codec for " + keyType.getName()
                    + " on WorkflowFamily '" + familyName + "'; configure .keyCodec(encoder, decoder)");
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

    private static String validateWorkflowName(@Nullable String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Workflow name must not be null or blank");
        }
        if (!SAFE_WORKFLOW_NAME.matcher(name).matches()) {
            throw new IllegalArgumentException(
                "Invalid workflow name '" + name + "': must start with an alphanumeric character and contain only "
                    + "[A-Za-z0-9._:/-] (max 191 chars)");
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
        return "WorkflowFamily[" + familyName + ", key=" + keyType.getSimpleName() + "]";
    }
}
