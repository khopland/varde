# Dashboard and endpoints

What you can see and do in a browser and over HTTP. See [operations](operations.md) for what to do when something is wrong.

## Dashboard (`varde-ui`)

With `varde-ui` on the classpath in a Spring Boot web application, the dashboard mounts inside your own server at `/varde`
(`varde.ui.path`). It auto-enables in `dev` mode when `spring-boot-devtools` is on the classpath — which Spring Boot strips
from packaged production JARs — and stays off otherwise unless you set `varde.ui.enabled=true`. It shows
[what is wrong](operations.md#something-is-wrong), topics, tasks and their lineage, batches, schedules, nodes and
indexes, and how far running tasks have come ([`reportProgress`](long-tasks.md#timeouts-and-progress)). You can revive, discard,
cancel, run, suspend and resume tasks, one at a time or in bulk, edit a dead letter's payload and revive it, check whether
dead letters' payloads still decode, pause topics and schedules, run a schedule now, cancel batches, set rate limits,
change the concurrency and delete retired topics.

In `dev` mode (local development, or test environments with `varde.ui.enabled=true` and `varde.ui.mode=dev`), anonymous
operator access is enabled so you can inspect and act on tasks immediately. In production (`varde.ui.mode=protected`, the
default whenever DevTools is absent), the dashboard is **fail-closed**: it refuses to start unless you provide a
`VardeUiUserResolver` bean or have Spring Security on the classpath.

A request is given up with HTTP 503 after 30 seconds (`requestTimeout` on the builder, `varde.ui.request-timeout`), and
each of its queries after 5 or 10. At most 8 requests run at once (`maxConcurrentRequests`,
`varde.ui.max-concurrent-requests`). Every `POST` requires the `X-Varde-Csrf` header, validates `Origin` and
`Sec-Fetch-Site` on embedded MVC mounts, and forwards Spring Security's CSRF token (from injected `<meta name="_csrf">`
/ `<meta name="_csrf_header">` tags or an `XSRF-TOKEN` cookie). Browsers send `Sec-Fetch-Site` only over HTTPS and to
`localhost`. Over plain HTTP behind a proxy that changes the `Host` header, let the proxy send `X-Forwarded-Host` and set
`server.forward-headers-strategy=framework`, or every `POST` gets 403 `forbidden_origin`.
An action that timed out may still have taken effect, so look before you repeat it. Lists are cut off at a fixed length, and
outcomes are read at most 31 days back from where the request starts.

**Non-web / standalone server:** In Spring Boot applications without Spring MVC (or with `varde.ui.standalone=true`), or
without Spring at all, `VardeUiServer` runs on its own JDK virtual-thread HTTP server (`127.0.0.1:8085`). It validates
`Host` and `Origin` on every request, refuses non-loopback addresses without `users(...)` or `authorizer(...)`, and needs
`allowedHosts` (`varde.ui.allowed-hosts`) behind a proxy or on `0.0.0.0` / `::`. To also limit how long a client may take to
send its request on the standalone server, start the JVM with `-Dsun.net.httpserver.maxReqTime=10` (seconds).

**Any other HTTP framework (Ktor, Javalin, Jakarta Servlet, Helidon, Quarkus, etc.):** Build a transport-agnostic `VardeUi`
with `VardeUi.builder(varde, dataSource).basePath("/varde").build()`, pass requests through your framework's own auth
middleware, and call `vardeUi.handle(new UiRequest(...))` with the resolved `UiUser`.

### Who may do what

Varde does not ship its own login system or static bearer tokens. Instead, the embedded dashboard runs inside your
application's HTTP stack so your existing authentication and authorization package (Spring Security, OIDC/OAuth2, Apache
Shiro, Pac4j, custom JWT/session filters, or a reverse proxy) protects `/varde/**`, and a `UiUser` tells Varde what each
signed-in person may do:

- `UiUser.operator(name)`: may change things and see payloads.
- `UiUser.viewer(name)`: read-only, and payloads are hidden (identifiers, headers and errors are still shown, so keep
  personal data out of those).
- `null`: API requests are refused with HTTP 403.

In Spring Boot, register a `VardeUiUserResolver` bean to bridge any auth library into `UiUser`:

```java
@Bean
VardeUiUserResolver vardeUiUsers() {
    return request -> {
        Principal user = request.getUserPrincipal();
        if (user == null) return null;
        return request.isUserInRole("VARDE_ADMIN")
            ? UiUser.operator(user.getName())
            : UiUser.viewer(user.getName());
    };
}
```

With Spring Security on the classpath and no custom `VardeUiUserResolver` bean, Varde uses `request.getUserPrincipal()` by
default: authenticated users get viewer access, or operator access if one of `varde.ui.operator-roles` matches
`request.isUserInRole(role)`. Make sure your `SecurityFilterChain` requires authentication for `/varde/**`.

For the standalone `VardeUiServer` (non-web apps or `varde.ui.standalone=true`), configure `VardeUiConfigurer` to read the
identity added by a proxy in front (and make sure the port is only reachable through that proxy):

```java
@Bean
VardeUiConfigurer dashboardUsers() {
    return builder -> builder.users(request -> {
        String name = request.getRequestHeaders().getFirst("X-Forwarded-User");
        return name == null ? null : ADMINS.contains(name) ? UiUser.operator(name) : UiUser.viewer(name);
    });
}
```

Every change is logged at `INFO` by `io.github.khopland.varde.ui.changes`, with who made it, what they asked for and how it
went: `anna did /api/topics/mail/pause?reason=outage: 200 {"paused":true}`. An export of a task is logged there too, as it
can take the payload along: `anna exported task 42: 200`. What they do to tasks, topics and batches is also in
the [history](operations.md#who-did-what), in the database.

## HTTP endpoints

With the Spring starter:

- `/actuator/varde` is an Actuator endpoint with an overview (`schema`, `mode`, `health`, aggregated `totals`, `topics`,
  `nodes`, `snapshots`, `rateLimits`, `concurrencies`, plus optional `ui` and `schedules`
  sections), per-topic details at `/actuator/varde/{topic}` (`404` for unknown topics; dead letters are returned as
  `RedactedTask` entries without payloads, headers, or error messages, and so is the preview of `dry-run`), and simple
  topic actions. Expose it like any other.
- `/actuator/info` includes a zero-DB-query `varde` section (`version`, `schema`, `mode`, `running`, `healthy`,
  registered `topics`, and active `modules`), controlled by `management.info.varde.enabled`.
- When `varde-ui` is enabled, Varde logs a single clickable `Varde UI available at http://...` line on
  `ApplicationReadyEvent` with the actual bound port.
- `varde.admin.enabled=true` mounts `/varde/admin` in your own Spring MVC application. It has no security of its own, so
  cover the path with yours. `varde.admin.path` moves it, and `varde.admin.query-timeout` (default `10s`) bounds each of its
  queries. See [Admin HTTP API](admin-api.md) for the full endpoint reference and
  [admin-openapi.yaml](admin-openapi.yaml) for the OpenAPI 3.1 specification.
  - It answers an unknown task with `404 Not Found`, bad input with `400 Bad Request`, and an action that does not apply now
    with `409 Conflict`.
  - The actions under `/varde/admin/topics/{topic}` that change tasks take either `taskIds` or filters (`identifier`,
    `headers`, `createdAfter`, `createdBefore`, `limit`). With `taskIds` they touch only those, so an empty list changes
    nothing. Without it they touch what matches the filters, at most 100 tasks unless `limit` says otherwise.
  - `POST /varde/admin/topics/{topic}/dead-letters/discard` accepts optional `reason` and `discardedBy` fields, stored on
    the discarded outcome and returned by `GET /varde/admin/tasks/{taskId}`.
  - `GET`, `PUT`, and `DELETE /varde/admin/rate-limits/{topic}` support HTTP `ETag`, `If-Match`, and `If-None-Match`
    headers for optimistic concurrency (`304 Not Modified` on `GET`, `412 Precondition Failed` on write mismatch). The
    existing `expectedRevision` field continues to return `409 Conflict` when used without precondition headers. An
    `expectedRevision` of `0` creates the override only if none exists, so of two concurrent creates one gets the `409`.
  - `GET /varde/admin/history` (`taskId` or `topic`, `before`, `limit`) tells [who did what](operations.md#who-did-what).
  - `GET /varde/admin/batches` (`running`, `before`, `limit`), `GET /varde/admin/batches/{id}` and
    `POST /varde/admin/batches/{id}/cancel` list, show and cancel batches.
