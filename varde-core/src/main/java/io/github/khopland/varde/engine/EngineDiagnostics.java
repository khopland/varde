package io.github.khopland.varde.engine;

import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TypeRef;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;

/**
 * Shared builders for structured {@link Diagnostic}s across startup exceptions, runtime errors, {@code VardeHealth},
 * and {@code Diagnosis}.
 */
final class EngineDiagnostics {

    private EngineDiagnostics() {}

    static Diagnostic dbUnreachable(SQLException unreachable) {
        String detail = unreachable.getMessage() != null ? unreachable.getMessage() : unreachable.toString();
        return Diagnostic.error("VRD-E101", "cannot connect to Postgres database")
            .location(Diagnostic.Location.Kind.DATABASE, "Varde DataSource", unreachable.getSQLState())
            .summary(detail)
            .note("Varde verifies database connectivity and schema compatibility before starting workers.")
            .fix("Check that PostgreSQL is running, reachable, and accepting connections")
            .fix("Verify JDBC URL, username, password, and connection pool settings",
                "spring.datasource.url=jdbc:postgresql://localhost:5432/<db>\nspring.datasource.username=<user>", "properties")
            .doc("docs/configuration.md#jdbc-settings")
            .build();
    }

    static Diagnostic topicSettingsDriftStartup(
        String topic, int version, List<Diagnostic.Comparison> comparisons
    ) {
        int nextVersion = version + 1;
        return Diagnostic.error("VRD-E201",
                "topic \"" + topic + "\" options differ from database at settingsVersion " + version)
            .location(Diagnostic.Location.Kind.DATABASE, "topic: " + topic)
            .comparisons(comparisons)
            .note("Varde refuses to overwrite stored topic options without a higher settingsVersion so rolling deploys "
                + "cannot silently clobber another version's settings.")
            .fix("If the options of this node are the right ones, set settingsVersion to " + nextVersion
                    + ". They then replace all stored options of the topic, for every node",
                "Java:   TopicOptions.builder()...settingsVersion(" + nextVersion + ").build()\n"
                    + "Spring: varde.topics." + topic + ".settings-version=" + nextVersion, "properties")
            .fix("Otherwise, align this node's options with the stored database values above")
            .doc("docs/tasks.md#options")
            .build();
    }

    static Diagnostic topicSettingsDriftRuntime(String topic, List<Diagnostic.Comparison> comparisons) {
        return Diagnostic.warning("VRD-W201", "topic \"" + topic + "\" options differ from database")
            .location(Diagnostic.Location.Kind.RUNTIME, "topic: " + topic)
            .comparisons(comparisons)
            .note("This is expected during a rolling deploy while old and new nodes overlap; once the deploy finishes, "
                + "all nodes should agree on the stored options.")
            .fix("If a deploy is not in progress, align this node's configuration with the stored values or deploy the "
                + "updated version with a higher settingsVersion")
            .doc("docs/tasks.md#options")
            .build();
    }

    static Diagnostic unknownTopicOverride(String name, Collection<String> available) {
        Diagnostic.Builder b = Diagnostic.error("VRD-E202", "topic options configured for unknown topic \"" + name + "\"")
            .location(Diagnostic.Location.Kind.PROPERTY, "varde.topics." + name + ".*")
            .comparison("configured topic", "configured", name, "registered topics",
                available.isEmpty() ? "(none)" : String.join(", ", available.stream().sorted().toList()));
        String closest = closestMatch(name, available);
        if (closest != null) {
            b.note("Did you mean \"" + closest + "\"?");
            b.fix("Rename the override to match \"" + closest + "\"",
                "varde.topics." + closest + ".*", "properties");
        } else {
            b.fix("Correct the topic name or remove the override from overrideTopicOptions(\"" + name
                + "\", ...) / varde.topics." + name + ".*");
        }
        return b.doc("docs/configuration.md#topics").build();
    }

    static Diagnostic producerOnlyTopicOverride(String name) {
        return Diagnostic.error("VRD-E203", "topic options configured for producer-only topic \"" + name + "\"")
            .location(Diagnostic.Location.Kind.PROPERTY, "varde.topics." + name + ".*")
            .note("This application only pushes to \"" + name + "\" and leaves its options to the node that handles it.")
            .fix("Remove the override on this producer node")
            .fix("Or, if this node has to create the topic, register it with the same options and settingsVersion as its handler",
                "varde.registerProducer(MY_TOPIC, options -> options.ordering(Ordering.SINGULAR)) // all that the handler sets", "java")
            .doc("docs/configuration.md#topics")
            .build();
    }

    static Diagnostic producerOnlyWithGlobs(List<String> includeGlobs, List<String> excludeGlobs) {
        return Diagnostic.error("VRD-E204", "producer-only node cannot configure include/exclude topic globs")
            .location(Diagnostic.Location.Kind.PROPERTY, "varde.worker.include-topics / exclude-topics")
            .comparison("include-topics", "configured", includeGlobs.toString(), "producer-only", "runs no topics")
            .comparison("exclude-topics", "configured", excludeGlobs.toString(), "producer-only", "runs no topics")
            .fix("Remove includeTopics(...) / excludeTopics(...) (varde.worker.include-topics / exclude-topics), "
                + "or disable producer-only mode to run workers on this node")
            .doc("docs/operations.md#producers-and-worker-pools")
            .build();
    }

    static Diagnostic unmatchedTopicGlob(String kind, String glob, Collection<String> available) {
        Diagnostic.Builder b = Diagnostic.error("VRD-E205",
                "worker " + kind + " pattern \"" + glob + "\" matches no registered topics")
            .location(Diagnostic.Location.Kind.PROPERTY, "varde.worker." + kind + "-topics")
            .comparison(kind + " glob", "pattern", glob, "registered topics",
                available.isEmpty() ? "(none)" : String.join(", ", available.stream().sorted().toList()));
        String closest = closestMatch(glob.replace("*", ""), available);
        if (closest != null) {
            b.note("Did you mean \"" + closest + "\"?");
        }
        return b.fix("Update or remove the pattern in " + kind + "Topics(...) or varde.worker." + kind + "-topics")
            .doc("docs/operations.md#producers-and-worker-pools")
            .build();
    }

    static Diagnostic onDeadLetterPayload(String topic, TypeRef<?> payloadType, TopicRef<?> target) {
        return Diagnostic.error("VRD-E207", "onDeadLetter of topic \"" + topic + "\" names a topic with another payload type")
            .location(Diagnostic.Location.Kind.SOURCE, "topic: " + topic)
            .comparison("payload type", "\"" + topic + "\"", payloadType.type().getTypeName(),
                "\"" + target.name() + "\"", target.payloadType().type().getTypeName())
            .note("The follow-up task has the payload of the dead letter.")
            .fix("Give both topics the same payload type, or make the second one key-only",
                "TopicRef.keyOnly(\"" + target.name() + "\")", "java")
            .doc("docs/tasks.md#when-a-task-fails-for-good")
            .build();
    }

    static Diagnostic onDeadLetterCircle(String topic, List<String> path) {
        return Diagnostic.error("VRD-E208", "onDeadLetter of topic \"" + topic + "\" goes in a circle")
            .location(Diagnostic.Location.Kind.SOURCE, "topics: " + String.join(" -> ", path))
            .note("A task that always fails would go round it for ever.")
            .fix("Leave out onDeadLetter on the last of them. If it comes from the defaults for all topics, take it away there",
                "options.onDeadLetter(null)", "java")
            .doc("docs/tasks.md#when-a-task-fails-for-good")
            .build();
    }

    static Diagnostic duplicateTopicRegistration(String topic, String firstBy, String secondBy) {
        return Diagnostic.error("VRD-E301", "topic \"" + topic + "\" is registered twice")
            .location(Diagnostic.Location.Kind.SOURCE, "topic: " + topic)
            .comparison("first registration", "registered by", firstBy, "second registration", secondBy)
            .note("With Spring Boot, handler beans are discovered and registered automatically.")
            .fix("Remove one of the duplicate registrations, or assign a distinct topic name in TopicRef",
                "TopicRef.of(\"" + topic + "-v2\", MyPayload.class)", "java")
            .doc("docs/tasks.md#topics-and-handlers")
            .build();
    }

    static Diagnostic nonReplaceableTopic(String topic, String what, @Nullable TopicOptions options) {
        int nextVersion = options != null ? options.settingsVersion() + 1 : 1;
        return Diagnostic.error("VRD-E206", "topic \"" + topic + "\" does not allow " + what)
            .location(Diagnostic.Location.Kind.RUNTIME, "topic: " + topic)
            .comparison("replaceable", "required", "true", "topic option", "false")
            .note("Replaceable topics maintain an extra index, to find the tasks of a key: to replace them, or to signal them.")
            .fix("Enable replaceable(true) on the topic (and bump settingsVersion if the topic already exists in DB)",
                "Java:   TopicOptions.builder().replaceable(true).settingsVersion(" + nextVersion + ").build()\n"
                    + "Spring: varde.topics." + topic + ".replaceable=true\n"
                    + "        varde.topics." + topic + ".settings-version=" + nextVersion, "properties")
            .doc("docs/tasks.md#pushing")
            .build();
    }

    static Diagnostic payloadTooLarge(String topic, int actualBytes, int maxBytes) {
        return Diagnostic.error("VRD-E403", "encoded payload for topic \"" + topic + "\" exceeds maxPayloadBytes")
            .location(Diagnostic.Location.Kind.RUNTIME, "topic: " + topic)
            .comparison("payload size", "actual", actualBytes + " bytes", "maxPayloadBytes", maxBytes + " bytes")
            .fix("Store large blobs in object storage and pass a reference in the payload, or raise maxPayloadBytes",
                "varde.max-payload-bytes=" + Math.max(actualBytes, maxBytes * 2), "properties")
            .doc("docs/configuration.md#engine")
            .build();
    }

    static Diagnostic missingCodec(String topic, String payloadType) {
        return Diagnostic.error("VRD-E401", "no PayloadCodec registered for " + payloadType + " on topic \"" + topic + "\"")
            .location(Diagnostic.Location.Kind.RUNTIME, "topic: " + topic, payloadType)
            .note("Built-in codecs handle String, byte[], and Void; POJOs and records require a JSON or custom codec.")
            .fix("Give Varde a codec for JSON, with Jackson 3 on the class path (the Spring starter does so if there is a JsonMapper)",
                "Varde.builder(dataSource).codecs(new JacksonPayloadCodecs(jsonMapper))", "java")
            .fix("Or write a codec of your own",
                "Varde.builder(dataSource).codecs(type -> type.type() == MyType.class ? myCodec : null)", "java")
            .doc("docs/tasks.md#topics-and-handlers")
            .build();
    }

    static Diagnostic wrongTransactionDataSource(@Nullable String activeTxDs, DataSource vardeDs) {
        String vardeDesc = describeDataSource(vardeDs);
        return Diagnostic.error("VRD-E501", "active transaction is bound to a different DataSource than Varde")
            .location(Diagnostic.Location.Kind.RUNTIME, "push / admin call inside active transaction")
            .comparison("DataSource", "active tx", activeTxDs != null ? activeTxDs : "(other DataSource)",
                "varde", vardeDesc)
            .note("Varde joins the caller's transaction so task pushes commit atomically with your database writes. "
                + "This only works when both use the same DataSource.")
            .fix("Point Varde at the same DataSource as your @Transactional code",
                "Spring: varde.data-source=<beanName>  (or annotate bean with @VardeDataSource)", "properties")
            .fix("Or push explicitly on a JDBC connection",
                "varde.on(connection).push(...)", "java")
            .doc("docs/configuration.md#several-data-sources")
            .build();
    }

    static Diagnostic unreadablePayload(
        String topic, long taskId, Duration age, String storedContentType,
        String expectedContentType, String codecName, String targetType, Throwable cause
    ) {
        String causeMsg = cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName();
        boolean withinGrace = age.compareTo(TopicWorker.UNREADABLE_WAIT) < 0;
        Diagnostic.Builder b = Diagnostic.error("VRD-E402",
                "cannot decode payload for topic \"" + topic + "\" (task #" + taskId + ", stored as '" + storedContentType + "')")
            .location(Diagnostic.Location.Kind.RUNTIME, "topic: " + topic + ", task #" + taskId,
                "age: " + formatAge(age))
            .comparison("contentType", "stored in task", storedContentType,
                "expected by node", expectedContentType + " (" + codecName + ")")
            .comparison("target type", "stored in task", null, "expected by node", targetType)
            .comparison("decoder error", "detail", causeMsg, "expected by node", null);
        if (withinGrace) {
            b.note("Task is less than 1 hour old; Varde will retry it uncounted so a newer node in a rolling deploy "
                + "can claim it. After 1 hour it counts as a normal failure.");
        } else {
            b.note("Task is older than the 1-hour rolling-deploy grace window and now counts as a normal failure.");
        }
        return b
            .fix("If the payload came from a newer deploy, wait for rollout to complete or configure your codec "
                + "(e.g. Jackson) to ignore unknown properties")
            .fix("To dead-letter unreadable payloads immediately instead of waiting 1 hour",
                "RetryPolicy.builder()...deadLetterAt(UnreadablePayloadException.class).build()", "java")
            .doc("docs/tasks.md#decisions")
            .build();
    }

    static Diagnostic poolSmallerThanDbSlots(int dbSlots, int maxPoolSize) {
        return Diagnostic.warning("VRD-W501", "maxDbInFlight (" + dbSlots + ") exceeds DataSource maximumPoolSize (" + maxPoolSize + ")")
            .location(Diagnostic.Location.Kind.PROPERTY, "varde.max-db-in-flight / spring.datasource.hikari.maximum-pool-size")
            .comparison("concurrency", "varde.max-db-in-flight", Integer.toString(dbSlots),
                "maximumPoolSize", Integer.toString(maxPoolSize))
            .note("Workers may queue waiting for JDBC connections when Varde's DB concurrency exceeds the pool size.")
            .fix("Increase the JDBC pool size or lower varde.max-db-in-flight",
                "spring.datasource.hikari.maximum-pool-size=" + Math.max(dbSlots + 4, maxPoolSize)
                    + "\n# or:\nvarde.max-db-in-flight=" + Math.max(1, maxPoolSize - 2), "properties")
            .doc("docs/configuration.md#jdbc-settings")
            .build();
    }

    static Diagnostic poolWaiting(String summary, long waiting, int maxPoolSize, @Nullable Instant since) {
        Diagnostic.Builder b = Diagnostic.warning("VRD-W502", "Varde database calls are waiting for JDBC connections")
            .location(Diagnostic.Location.Kind.RUNTIME, "connection pool")
            .summary(summary)
            .since(since);
        if (maxPoolSize > 0) {
            b.comparison("pool", "threads waiting", Long.toString(waiting), "maximumPoolSize", Integer.toString(maxPoolSize));
        }
        return b
            .fix("Raise the DataSource pool size or lower varde.max-db-in-flight",
                "spring.datasource.hikari.maximum-pool-size=" + (maxPoolSize > 0 ? maxPoolSize + 10 : 20), "properties")
            .doc("docs/configuration.md#jdbc-settings")
            .build();
    }

    static Diagnostic listenDeaf(String summary, @Nullable Instant since) {
        return Diagnostic.warning("VRD-W503", "node is not receiving Postgres LISTEN/NOTIFY wake-ups")
            .location(Diagnostic.Location.Kind.RUNTIME, "WakeUpBus")
            .summary(summary)
            .since(since)
            .note("Without LISTEN/NOTIFY, tasks pushed by other nodes are only discovered on the idle poll interval.")
            .fix("Point varde.listen-url at Postgres directly (bypassing transaction-mode poolers like PgBouncer)",
                "varde.listen-url=jdbc:postgresql://<postgres-host>:5432/<db>", "properties")
            .doc("docs/configuration.md#jdbc-settings")
            .build();
    }

    static Diagnostic cleanupBlocked(
        String summary, String advice, @Nullable Long pid, boolean needsGrant, @Nullable Instant since
    ) {
        Diagnostic.Builder b = Diagnostic.warning("VRD-W101", "Postgres autovacuum/cleanup is blocked on Varde tables")
            .location(Diagnostic.Location.Kind.DATABASE, "varde.run_queue")
            .summary(summary)
            .since(since);
        if (pid != null) {
            b.fix("Inspect or terminate the blocking backend (pid " + pid + ")",
                "SELECT pid, state, query_start, left(query, 120) FROM pg_stat_activity WHERE pid = " + pid + ";\n"
                    + "-- If safe to cancel/terminate:\nSELECT pg_terminate_backend(" + pid + ");", "sql");
        } else if (needsGrant) {
            b.fix("Grant pg_read_all_stats so Varde can identify the blocking backend",
                "GRANT pg_read_all_stats TO <varde_role>;", "sql");
        } else {
            b.fix(advice);
        }
        return b.doc("docs/database.md#long-transactions").build();
    }

    static Diagnostic noHandler(String topic, String summary, Collection<String> localTopics, @Nullable Instant since) {
        Diagnostic.Builder b = Diagnostic.warning("VRD-W202", "no running node handles topic \"" + topic + "\"")
            .location(Diagnostic.Location.Kind.RUNTIME, "topic: " + topic)
            .summary(summary)
            .since(since);
        if (!localTopics.isEmpty()) {
            b.comparison("handler", "queued topic", topic, "topics on this node",
                String.join(", ", localTopics.stream().sorted().toList()));
            String closest = closestMatch(topic, localTopics);
            if (closest != null) {
                b.note("This node handles \"" + closest + "\" — if the topic was renamed, keep \"" + topic + "\" in its TopicRef.");
            }
        }
        return b
            .fix("Start a node that handles \"" + topic + "\", or register a handler for TopicRef.of(\"" + topic + "\", ...)",
                "TopicRef.of(\"" + topic + "\", MyPayload.class)", "java")
            .doc("docs/operations.md#something-is-wrong")
            .build();
    }

    static String describeDataSource(DataSource ds) {
        String simple = ds.getClass().getSimpleName();
        try {
            var poolNameMethod = ds.getClass().getMethod("getPoolName");
            Object poolName = poolNameMethod.invoke(ds);
            if (poolName != null) {
                return simple + " (" + poolName + ")";
            }
        } catch (ReflectiveOperationException ignored) {
            // Not a HikariDataSource
        }
        return simple;
    }

    static @Nullable String closestMatch(String needle, Collection<String> candidates) {
        String best = null;
        int bestDist = Integer.MAX_VALUE;
        int threshold = Math.max(2, needle.length() / 3);
        for (String candidate : candidates) {
            int dist = levenshtein(needle, candidate);
            if (dist < bestDist && dist <= threshold) {
                bestDist = dist;
                best = candidate;
            }
        }
        return best;
    }

    private static int levenshtein(String a, String b) {
        int[] prev = new int[b.length() + 1];
        int[] curr = new int[b.length() + 1];
        for (int j = 0; j <= b.length(); j++) {
            prev[j] = j;
        }
        for (int i = 1; i <= a.length(); i++) {
            curr[0] = i;
            for (int j = 1; j <= b.length(); j++) {
                int cost = a.charAt(i - 1) == b.charAt(j - 1) ? 0 : 1;
                curr[j] = Math.min(Math.min(curr[j - 1] + 1, prev[j] + 1), prev[j - 1] + cost);
            }
            int[] tmp = prev;
            prev = curr;
            curr = tmp;
        }
        return prev[b.length()];
    }

    private static String formatAge(Duration age) {
        if (age.isNegative()) {
            return "0s";
        }
        if (age.toHours() >= 1) {
            return age.toHours() + "h " + age.toMinutesPart() + "m";
        }
        if (age.toMinutes() >= 1) {
            return age.toMinutes() + "m";
        }
        return age.toSeconds() + "s";
    }
}
