# Extensions

`TopicExtension` is Varde's JVM extension SPI for cross-cutting behavior: traffic control, context propagation, payload
validation, task decoration, observability, and companion modules.

Extensions are resolved once per topic on `start()` (and cached per topic on first push for `PushInterceptor`). Topics
that do not match an extension pay zero runtime overhead and share round trips with the other tasks of the topic.

Register an extension on `Varde.Builder.extension(ext)` or expose it as a Spring `@Bean` (use `@Order` when registration
order matters).

## Hooks

| Hook | When it runs | Typical uses |
|---|---|---|
| `claimGate(topic, options)` | Before claiming from Postgres, after claim, and when the batch finishes | Rate limits, circuit breakers, shared bulkheads, maintenance windows |
| `taskInterceptor(topic, options)` | Around `TaskHandler.handle`, inside `VardeObserver.Scope` and before `RetryPolicy` | Context binding, task decoration (`ForwardingTask`), exception mapping, failure tracking |
| `batchInterceptor(topic, options)` | Around `BatchHandler.handle` | Same as `TaskInterceptor` for batch topics |
| `pushInterceptor(topic, options)` | Before a `TaskDraft` is encoded and inserted (producer and child pushes) | Header stamping (tenant, auth), validation, dedup-key normalization |
| `batchContext(topic, options)` | Once per claimed batch, exposed via `Task.context(Class)` | Per-batch lookup caches, staged outbound calls |
| `observer()` | Composed into the engine's `VardeObserver` | Post-commit `TaskEvent`s (`Completed`, `DeadLettered`, `LostClaim`), `system_meta` |
| `onBeforeStart(registrar)` | Before topology freezes in `start()` | Registering internal driver topics (used by `varde-workflow` and `varde-feed`) |
| `onStart(context)` / `onClose()` | Startup (before workers claim) and shutdown (after workers drain) | Creating state, background timers, accessing `dataSource()`, `clock()`, `varde()`, `admin()` |
| `diagnostics()` | On `Varde.health()` | Informational key/value status under `VardeHealth.extensionDiagnostics()` |

A `Varde` that is closed and started again calls `onStart` and `onClose` again, so `onStart` should not count on fresh fields.
What an extension throws, also an `Error`, fails the task or claim at hand, and never stops a worker.

## Claim gates

A `ClaimGate` throttles or pauses claiming without querying Postgres or touching manual operator pauses:

```java
public final class MaintenanceWindowExtension implements TopicExtension {
    private volatile ExtensionContext ctx;
    private volatile boolean frozen;

    @Override public String name() { return "maintenance-window"; }

    @Override
    public void onStart(ExtensionContext context) {
        this.ctx = context;
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        return maxTasks -> frozen
            ? ClaimGate.ClaimPermit.defer(Duration.ofSeconds(5))
            : ClaimGate.ClaimPermit.allow(maxTasks);
    }

    public void setFrozen(boolean frozen) {
        this.frozen = frozen;
        if (!frozen && ctx != null) {
            ctx.workerTopics().keySet().forEach(ctx::wakeTopic);
        }
    }
}
```

- Multiple gates run in registration order; each `Allow(n)` narrows `maxTasks` for downstream gates.
- Every gate that allowed receives `afterClaim(allowed, claimed)` in reverse order (including when a later gate defers
  or Postgres returns fewer rows than allowed), so token buckets can refund `allowed - claimed` permits.
- `onBatchFinished(claimed)` runs in reverse order when claimed tasks finish (including payload decode failures), so
  concurrency limiters never leak permits.
- Always read time from `ExtensionContext.clock()` so virtual-clock tests remain deterministic.

## Interceptors and task decoration

`TaskInterceptor` and `BatchInterceptor` wrap handlers with the first registered extension outermost. They run inside
`VardeObserver.Scope` (so MDC and trace spans are active) and before `RetryPolicy` classifies thrown exceptions.

To decorate a `Task` for downstream interceptors and the handler—for example, to normalize headers or unwrap a payload
with `ForwardingTask`—pass the wrapped task to `next.proceed(wrapped)`:

```java
@Override
public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
    return (task, next) -> next.proceed(new ForwardingTask<Object>() {
        @Override protected Task<?> delegate() { return task; }

        @Override
        public Map<String, String> headers() {
            Map<String, String> copy = new LinkedHashMap<>(task.headers());
            copy.putIfAbsent("tenant", "default");
            return Map.copyOf(copy);
        }
    });
}
```

The replacement must keep the same `id()` and `topic()` (and for `BatchInterceptor`, the same batch size and order).

## Push interceptors

`PushInterceptor` sees every `TaskDraft` before encoding and insertion, for both producer pushes (`varde.push`,
`pushAll`, `varde.on(conn)`) and child pushes (`task.push`, `task.pushAll`):

```java
@Override
public PushInterceptor pushInterceptor(String topic, @Nullable TopicOptions options) {
    return (draft, ctx) -> {
        String tenant = CurrentTenant.get();
        if (tenant == null && !ctx.isChild()) {
            throw new IllegalStateException("Missing tenant context");
        }
        return tenant == null ? draft : draft.toBuilder().header("tenant", tenant).build();
    };
}
```

A few things to keep in mind:
- `pushInterceptor` is resolved on the first push to each topic and does **not** consult `appliesTo`. `options` is
  `null` when this node did not register the topic (for example on a producer-only node).
- Throwing rejects the push before any SQL runs (for child pushes, the exception is thrown inside the handler at
  `task.push(...)`).
- Returning a draft for a different topic or payload type is rejected.
- Scheduled enqueues from `varde-recurring` and admin revives/replays are not pushes and are not intercepted.

## Observers and batch contexts

A `TopicExtension` can package a `VardeObserver` and/or a `BatchContextRegistration` alongside its gates and
interceptors so users only register one extension:

- **`observer()`** is queried when the engine is built and composed with explicitly registered observers. Use it when
  an extension needs post-commit `TaskEvent`s (such as `TaskEvent.Completed`, `TaskEvent.DeadLettered`, or
  `TaskEvent.LostClaim`) or `system_meta` propagation.
  An observer that keeps something on the thread, such as a trace, should implement `captureContext()`, so that
  [`TopicScope.capture()`](tasks.md#several-threads-in-one-handler) takes it to other threads. `openHeaderScope(headers)` is
  called around the code of a workflow run, with the headers of that run.
- **`batchContext(topic, options)`** is queried per worker topic after `onStart(context)` when `appliesTo` is true, so
  the factory can use resources initialized at startup. Handlers reach it through `task.context(MyContext.class)`. See
  [pipelines and batches](pipelines.md#batch-contexts) for `BatchContext` details.

## Testing with `ExtensionHarness`

`ExtensionHarness` in `varde-junit` runs your extension with no database and a movable clock:

```java
try (ExtensionHarness h = ExtensionHarness.of(myExtension).topic("orders").start()) {
    TaskDraft<String> draft = h.push(TaskDraft.of(OrdersTopic.class, "order-1", "payload"));
    assertThat(draft.headers()).containsEntry("tenant", "acme");

    assertThat(h.claim("orders", 10, 5).claimed()).isEqualTo(5);
    h.finishBatch("orders", 5);

    Task<String> task = TestTask.of(OrdersTopic.class, "order-1", "payload");
    assertThat(h.run("orders", task, t -> Decision.success())).isEqualTo(Decision.success());
}
```

For full end-to-end tests with Postgres, transactions, observers, and `BatchContext`, register the extension on
`Varde.Builder` inside a `VardeExtension` / `@VardeTest` test.
