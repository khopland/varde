# Compile-time linter (`varde-compiler`)

> **Experimental.** `varde-compiler` is a zero-dependency `javac` annotation processor (Java 25+)
> that catches workflow replay bugs and Spring annotation mistakes at compile time—before a single
> test or pod starts.

## Setup

### Maven

Add `varde-compiler` to `<annotationProcessorPaths>` in `maven-compiler-plugin`. It adds **zero**
runtime dependencies to your application.

```xml
<plugin>
  <groupId>org.apache.maven.plugins</groupId>
  <artifactId>maven-compiler-plugin</artifactId>
  <configuration>
    <annotationProcessorPaths>
      <path>
        <groupId>io.github.khopland.varde</groupId>
        <artifactId>varde-compiler</artifactId>
        <version>${varde.version}</version>
      </path>
    </annotationProcessorPaths>
    <compilerArgs>
      <!-- Optional: promote missing @VardeName warnings to errors -->
      <arg>-Avarde.severity.missing_name=ERROR</arg>
    </compilerArgs>
  </configuration>
</plugin>
```

### Gradle

```kotlin
dependencies {
    annotationProcessor("io.github.khopland.varde:varde-compiler:$vardeVersion")
}
```

## Rules

Every rule can be suppressed locally with `@SuppressWarnings("varde:<id>")` (or
`@SuppressWarnings("varde:all")`) and configured globally with
`-Avarde.severity.<snake_case_id>=ERROR|WARN|OFF` (for example `-Avarde.severity.missing_name=ERROR`).

| Rule ID | Default | What it catches |
|---|---|---|
| `varde:non-determinism` | `ERROR` | `Instant.now()`, `LocalDate.now()`, `System.currentTimeMillis()`, `UUID.randomUUID()`, `Math.random()`, `Random`, `Thread.sleep`, and `HashMap`/`HashSet`/`Map.of`/`Set.of` iteration driving `Flow`, or as the items of `mapParallel`/`forEachParallel`, outside `flow.step(...)` (including private helper methods and `Workflow.Builder` control lambdas). |
| `varde:flow-in-step` | `ERROR` | Calling recording `Flow` methods (`step`, `transact`, `sleep`, `await`, `fork`, `race`, `mapParallel`, `push`, `publish`, `compensate`, `child`, etc.) inside a `step`/`transact`/`compensate` lambda. Allows `flow.idempotencyKey()`, `flow.now()`, `flow.runId()`, `flow.businessKey()`, `flow.workflowVersion()`. |
| `varde:idempotency-key-outside-step` | `ERROR` | Calling `flow.idempotencyKey()` outside a step lambda. |
| `varde:flow-escape` | `ERROR` | Using the parent `Flow` inside a branch of `fork`, `race`, `mapParallel` or `forEachParallel`, capturing `Flow` in async/thread APIs (`CompletableFuture.*Async`, `Executor`, `Thread`, `parallelStream`), or storing `Flow` in a field. |
| `varde:untyped-generic-step` | `ERROR` | Returning a parameterized type (such as `List<T>`, `Map<K, V>`, `Optional<T>`) from `flow.step`/`flow.transact` without a `TypeRef` (a list has `flow.stepList`/`flow.transactList`), or passing a generic `Class` literal like `List.class` to `Workflow.Builder#step`. |
| `varde:misplaced-compensate` | `ERROR` | `flow.compensate(...)` not placed immediately after `step`, `stepList`, `transact`, `transactList`, `transactVoid`, `child`, or `startChild`. |
| `varde:continue-as-new` | `ERROR` | `flow.continueAsNew(...)` not written as `throw flow.continueAsNew(...)`, or passed a value not assignable to the workflow's declared input type. |
| `varde:invalid-name` | `ERROR` | Blank or illegal characters (`/`, `[`, `]`, `#`, newline) in step/`patched` names, or invalid `@VardeName` persisted names. |
| `varde:workflow-signature` | `ERROR` | `@VardeWorkflow` static methods, missing `Flow` parameter, extra parameters, neither/both of `value` and `spec`, or input/return type mismatch against `WorkflowSpec<I, O>`. |
| `varde:transactional-workflow` | `ERROR` | `@VardeWorkflow` method annotated with `@Transactional` (directly or inherited from the class) unless propagation is `NOT_SUPPORTED`, `NEVER`, or `SUPPORTS`. |
| `varde:task-signature` | `ERROR` | `@VardeTask` static methods, invalid return types (not `void`/`Void`/`Decision`), payload mismatch against `TopicSpec<T>`, or combining `@VardeTask` with `@VardeScheduled`. |
| `varde:scheduled-signature` | `ERROR` | `@VardeScheduled` static methods, invalid return/parameter types, setting neither or both of `cron` and `fixedRate`, invalid literal `zone`/`fixedRate`, or non-5-field / `?` cron literals (Spring `${...}` placeholders are skipped). |
| `varde:builder-invalid` | `ERROR` | `Workflow.Builder` duplicate step names in the same scope, invalid modifier placement (`.retry`, `.onError`, `.compensate`, `.concurrency`, `.onTimeout`, `.where` signal mismatch, `.method` after steps), and unknown `awaitChild` targets. |
| `varde:missing-name` | `WARN` | Concrete `TopicSpec` or `WorkflowSpec` missing `@VardeName` (promote to `ERROR` in production builds so renaming a class never renames a persisted topic/workflow). |
| `varde:duplicate-name` | `ERROR` | Two topics or two workflows in the same module resolving to the same persisted name. |
| `varde:raw-type-ref` | `ERROR` | Raw `new TypeRef() {}` or unresolved type variable `new TypeRef<T>() {}`. |
| `varde:non-serializable-payload` | `WARN` | Non-static inner classes or non-record payload/signal/step-result classes with neither a no-arg constructor nor `@JsonCreator`. |
