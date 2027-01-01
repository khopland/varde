# Admin HTTP API

`varde-spring-boot-starter` includes an opt-in Spring MVC REST API for `VardeAdmin` (and `RateLimitAdmin` when
`varde-ratelimit` is on the classpath). Turn it on with:

```properties
varde.admin.enabled=true
varde.admin.path=/varde/admin          # default
varde.admin.query-timeout=10s          # default; PT0S disables the per-query timeout
```

The full machine-readable contract is in [admin-openapi.yaml](admin-openapi.yaml) (OpenAPI 3.1.0). For Actuator
endpoints and the web dashboard, see [Dashboard and endpoints](dashboard.md#http-endpoints), and for `VardeAdmin` from Java,
[Operations](operations.md#vardeadmin).

> [!WARNING]
> `/varde/admin` has no authentication or authorization of its own. Protect the path with Spring Security or your
> reverse proxy. When a request carries an authenticated `Principal`, its name is recorded in admin history and as the
> default `updatedBy` on rate-limit changes.

## Conventions

- **Status codes:** `400 Bad Request` (`{"error": "..."}`) for invalid input, `404 Not Found` for unknown tasks,
  batches, or overrides, `409 Conflict` when an action does not apply (such as `decode-check` on a node without the
  topic's handler, or a rate-limit `expectedRevision` mismatch), and `412 Precondition Failed` when `If-Match` or
  `If-None-Match` does not match on rate-limit writes.
- **Bulk actions & limits:** `POST /topics/{topic}/...` actions accept either `taskIds` (at most `10000` entries; an
  empty list changes nothing) or selector filters (`identifier`, `headers`, `createdAfter`, `createdBefore`, `limit`,
  default `100`, max `10000`). Actions on dead letters also take `errorContains`, `errorSignature`, `deadAfter` and
  `deadBefore`; the other actions answer `400` to those, except that `suspended/resume` finds `errorContains` in the
  reason of a suspended task. With `taskIds`, all filters are ignored. `POST /topics/{topic}/tasks` accepts at most
  `10000` tasks per request. Paginated `GET` list endpoints reject `limit < 1` or `limit > 500` (`> 1000` for `/tasks/{taskId}/lineage`)
  with `400 Bad Request`.
- **Timestamps and durations:** JSON uses ISO-8601 strings (`2026-12-23T12:00:00Z`, `PT5S`).

## Endpoints

### Health & Diagnostics

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Node health snapshot (`VardeHealth`) |
| `GET` | `/diagnose` | Queue and node diagnosis (`Diagnosis`) |
| `GET` | `/history` | Manual admin history (`taskId` or `topic`, `before`, `limit=100`) |
| `GET` | `/nodes` | Worker nodes in `varde.node` |
| `GET` | `/index-stats` | Size and estimated bloat of the indexes of the queue, `varde.run_queue` |
| `GET` | `/snapshots` | Queue depth and age snapshots for all topics |

### Topics

| Method | Path | Description |
|---|---|---|
| `GET` | `/topics` | List all topics with ordering, retention, pause status, and lane blocking |
| `GET` | `/topics/{topic}/stats` | Current counts (`ready`, `active`, `scheduled`, `deadLetter`, `suspended`) |
| `DELETE` | `/topics/{topic}` | Delete a retired topic with its history (`404` if unknown, `409` while something uses it) |
| `GET` | `/topics/{topic}/dead-letters` | List dead letters (`afterTaskId=0`, `limit=50`) |
| `GET` | `/topics/{topic}/dead-letters/groups` | Dead letters by what went wrong, with a `signature` to use as `errorSignature` (`limit=100`) |
| `GET` | `/topics/{topic}/suspended` | List suspended tasks (`afterTaskId=0`, `limit=50`) |
| `GET` | `/topics/{topic}/active` | List currently running tasks (`limit=50`) |
| `POST` | `/topics/{topic}/tasks` | Push raw tasks (`ManualTaskRequest[]` → `{"taskIds": [...]}`) |
| `POST` | `/topics/{topic}/pause` | Pause a topic cluster-wide (`{reason, pausedBy}` → `{"paused": bool}`) |
| `POST` | `/topics/{topic}/resume` | Resume a paused topic (`{"resumed": bool}`) |
| `POST` | `/topics/{topic}/dead-letters/revive` | Revive dead letters, all at once or at `ratePerSecond`, which `burst` and `startAt` need (`{"revived": int, "nextRunAt": instant}`) |
| `POST` | `/topics/{topic}/dead-letters/discard` | Discard dead letters with optional `reason` and `discardedBy` (`{"discarded": int}`) |
| `POST` | `/topics/{topic}/suspend` | Suspend queued tasks with optional `reason` (`{"suspended": int}`) |
| `POST` | `/topics/{topic}/suspended/resume` | Resume suspended tasks (`{"resumed": int}`) |
| `POST` | `/topics/{topic}/cancel` | Cancel waiting tasks or request cancel on running ones (`{"cancelled": int}`) |
| `POST` | `/topics/{topic}/run-now` | Promote delayed or retrying tasks to run now (`{"promoted": int}`) |
| `POST` | `/topics/{topic}/reschedule` | Move waiting tasks to `runAt` (`{"rescheduled": int}`) |
| `POST` | `/topics/{topic}/query` | Query tasks in `QUEUE`, `DEAD_LETTER`, or `OUTCOME` scope (`limit=50`, `descending=false`) |
| `POST` | `/topics/{topic}/dry-run` | Count and preview tasks matching a selector (`{"count": long, "preview": [...]}`) |
| `POST` | `/topics/{topic}/decode-check` | [Whether payloads decode](operations.md#check-payloads-before-a-deploy), in a scope as for `query` (`limit=50`; `409` if this node does not know the topic) |

### Tasks

| Method | Path | Description |
|---|---|---|
| `GET` | `/tasks/{taskId}` | Task summary across queue, dead letters, and retained outcomes |
| `GET` | `/tasks/{taskId}/explain` | Ordered reasons why the task is or isn't running |
| `GET` | `/tasks/{taskId}/attempts` | The latest 20 failed attempts with their stack traces |
| `GET` | `/tasks/{taskId}/export` | The task as JSON for a [test](testing.md#a-task-from-production), with its payload (`omitPayload`, `redactHeaders=a,b`, `redactAllHeaders`, `omitOnce`, `omitSignals`, `omitTraces`) |
| `GET` | `/tasks/{taskId}/lineage` | Parent/child lineage tree (`limit=1000`) |
| `POST` | `/dead-letters/{taskId}/revive-with-payload` | Revive a dead letter with a replacement payload (`{"taskId": long}`) |
| `GET` | `/resolve-task-id` | Resolve task id closest to `timestamp` (`preceding=false`) |

### Batches

| Method | Path | Description |
|---|---|---|
| `GET` | `/batches` | List batches newest first (`running=false`, `before`, `limit=100`) |
| `GET` | `/batches/{batchId}` | Batch state and member counts |
| `POST` | `/batches/{batchId}/cancel` | Cancel a batch and its waiting members (`{"cancelled": bool}`) |
| `GET` | `/batches/by-key/{key}` | Active (open or sealed) batch holding external `key` (`404` if none) |
| `POST` | `/batches/by-key/{key}/cancel` | Cancel the active batch holding external `key` (`{"cancelled": bool}`) |

### Concurrency

| Method | Path | Description |
|---|---|---|
| `GET` | `/concurrency` | List active concurrency and batch-size overrides |
| `GET` | `/concurrency/{topic}` | Get concurrency override for a topic (`404` if none) |
| `PUT` | `/concurrency/{topic}` | Set concurrency override (any non-empty combination of `perNode` `1..10000`, `globalMax` `1..1000000`, `batchSize` `1..10000`) |
| `DELETE` | `/concurrency/{topic}` | Clear concurrency override (`{"cleared": bool}`) |

### Schedules (`varde-recurring`)

What is done to a schedule is not in the admin history.

| Method | Path | Description |
|---|---|---|
| `GET` | `/schedules` | List recurring schedules |
| `GET` | `/schedules/{name}` | Get one (`404` if none) |
| `POST` | `/schedules/{name}/pause` | Pause it (`{"paused": bool}`) |
| `POST` | `/schedules/{name}/resume` | Resume it (`{"resumed": bool}`) |
| `POST` | `/schedules/{name}/run-now` | Push its task now, also while it is paused (`{"fired": bool}`) |

### Rate Limits (`varde-ratelimit`)

| Method | Path | Description |
|---|---|---|
| `GET` | `/rate-limits` | List active cluster-wide rate-limit overrides |
| `GET` | `/rate-limits/{topic}` | Get rate-limit override; returns `ETag`, honours `If-None-Match` (`304`) |
| `PUT` | `/rate-limits/{topic}` | Set rate-limit override (`{permits, per, burst, updatedBy, expectedRevision}`); supports `If-Match` / `If-None-Match` (`412`) |
| `DELETE` | `/rate-limits/{topic}` | Clear rate-limit override (`expectedRevision` query param or `If-Match` header) |

## Examples

### Diagnose and inspect a stuck task

```bash
curl -s http://localhost:8080/varde/admin/diagnose | jq .
curl -s http://localhost:8080/varde/admin/tasks/4711/explain | jq .
```

### Pause a topic, preview dead letters, and revive them

```bash
curl -s -X POST http://localhost:8080/varde/admin/topics/orders/pause \
  -H 'Content-Type: application/json' \
  -d '{"reason": "downstream maintenance", "pausedBy": "kari"}'

curl -s -X POST http://localhost:8080/varde/admin/topics/orders/dry-run \
  -H 'Content-Type: application/json' \
  -d '{"scope": "DEAD_LETTER", "errorContains": "Connection refused", "limit": 10}' | jq .

curl -s -X POST http://localhost:8080/varde/admin/topics/orders/dead-letters/revive \
  -H 'Content-Type: application/json' \
  -d '{"errorContains": "Connection refused", "limit": 500}' | jq .
```

### Revive everything with the same error, ten each second

```bash
curl -s http://localhost:8080/varde/admin/topics/orders/dead-letters/groups | jq '.[0]'

curl -s -X POST http://localhost:8080/varde/admin/topics/orders/dead-letters/revive \
  -H 'Content-Type: application/json' \
  -d '{"errorSignature": "java.net.ConnectException @ com.shop.Stock.reserve", "limit": 5000, "ratePerSecond": 10}' | jq .
```

### Edit a dead letter's payload and revive it

```bash
curl -s -X POST http://localhost:8080/varde/admin/dead-letters/4711/revive-with-payload \
  -H 'Content-Type: application/json' \
  -d '{"contentType": "json", "payload": "{\"orderId\":4711,\"amount\":5}"}' | jq .
```

### Update a rate limit with optimistic concurrency

```bash
# Create only if no override exists yet
curl -i -X PUT http://localhost:8080/varde/admin/rate-limits/orders \
  -H 'Content-Type: application/json' \
  -H 'If-None-Match: *' \
  -d '{"permits": 50, "per": "PT1S", "burst": 100}'

# Conditional update using the ETag returned above
curl -i -X PUT http://localhost:8080/varde/admin/rate-limits/orders \
  -H 'Content-Type: application/json' \
  -H 'If-Match: "1"' \
  -d '{"permits": 25, "per": "PT1S", "burst": 50}'
```
