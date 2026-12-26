package io.github.khopland.varde.quarkus.runtime;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.OptionalLong;

import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

/** What is read when the application starts. */
@ConfigMapping(prefix = "quarkus.varde")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface VardeConfig {
    /** Whether Varde starts with the application. If not, call {@code Varde.start()}. */
    @WithDefault("true")
    boolean autoStart();

    /** What this node does with tasks. */
    @WithDefault("worker")
    Mode mode();

    /** Which topics a worker node runs. */
    Worker worker();

    /** What the node is called in the dashboard and the logs. By default {@code varde-} and the process id. */
    Optional<String> nodeName();

    /** The Postgres schema with Varde's tables. */
    @WithDefault("varde")
    String schema();

    /** Whether to create and upgrade the tables at start. */
    @WithDefault("true")
    boolean migrateSchema();

    /** Whether topics that are new to the database start paused. */
    @WithDefault("false")
    boolean startNewTopicsPaused();

    /** Whether Varde's own transactions wait until Postgres has written them to disk. */
    @WithDefault("true")
    boolean synchronousCommit();

    /** Whether to listen for new tasks, and not only poll for them. */
    @WithDefault("true")
    boolean listenNotifications();

    /** JDBC URL for the connection that listens, if the data source goes through PgBouncer in transaction mode. */
    Optional<String> listenUrl();

    /** How often a node says that it is alive. By default 5 s, and 2 s in dev mode. */
    Optional<Duration> heartbeatInterval();

    /** How long after its last heartbeat a node's tasks are given to others. By default 30 s, and 6 s in dev mode. */
    Optional<Duration> nodeLease();

    /** How long running tasks may go on when the application stops. By default 30 s, and 2 s in dev mode. */
    Optional<Duration> shutdownDrainTimeout();

    /** Whether to use timings that let a handler wait at a breakpoint. By default, if a debugger started this JVM. */
    Optional<Boolean> debugging();

    /** How long nodes that are gone are kept. */
    @WithDefault("7d")
    Duration nodeRetention();

    /** How long finished batches are kept. */
    @WithDefault("30d")
    Duration batchRetention();

    /** How long the history of what was done in the dashboard and the admin API is kept. */
    @WithDefault("30d")
    Duration adminHistoryRetention();

    /** Most database operations at once. By default 16, or the size of the connection pool if that is smaller. */
    OptionalInt maxDbInFlight();

    /** The largest payload that can be pushed, or 0 for no limit. */
    @WithDefault("0")
    int maxPayloadBytes();

    /** Whether heartbeats have two connections of their own, so that a busy pool can't make the node look dead. */
    @WithDefault("true")
    boolean dedicatedHeartbeatPool();

    /** Task headers to have in the MDC while a handler runs. */
    Optional<List<String>> mdcHeaders();

    /** Headers that follow a chain of work. */
    Headers headers();

    /** The last log lines of a failed attempt, which are kept with it in the database. */
    FailureLogs failureLogs();

    /** Health limits for all topics together. */
    Health health();

    /** Dev mode. */
    Dev dev();

    /** Options of every topic. */
    Topic defaults();

    /** Options by topic, over what its handler says and {@code defaults}. */
    Map<String, Topic> topics();

    /** Workflows. */
    Workflow workflow();

    /** Feeds. */
    Feed feed();

    /** Schedules. */
    Recurring recurring();

    /** Metrics. */
    Metrics metrics();

    /** The dashboard. */
    Ui ui();

    /** The admin REST API. */
    Admin admin();

    /** What a node does with tasks. */
    enum Mode {
        /** Runs the tasks of the topics it has handlers for. */
        WORKER,
        /** Only pushes tasks. */
        PRODUCER_ONLY
    }

    /** Which topics a worker node runs, so that deployments of the same code can run different ones. */
    interface Worker {
        /** Topics this node runs, by name or with * for any characters. By default all. */
        Optional<List<String>> includeTopics();

        /** Topics this node doesn't run, by name or with * for any characters. Wins over include-topics. */
        Optional<List<String>> excludeTopics();
    }

    /** Headers that follow a chain of work. */
    interface Headers {
        /** Names of the headers that tasks and workflow runs hand on to the work they start. */
        Optional<List<String>> propagate();

        /** Where those headers are in the MDC, by the name of the header. */
        Map<String, String> mdc();

        /** Names of the headers to have in the OpenTelemetry baggage, which is sent to the services a handler calls. */
        Optional<List<String>> baggage();
    }

    /** The last log lines of a failed attempt. */
    interface FailureLogs {
        /** Whether to keep them. By default only in dev mode, since log lines may hold personal data. */
        Optional<Boolean> enabled();

        /** How many lines to keep, from 1 to 500. */
        @WithDefault("50")
        int maxLines();

        /** About how many bytes they may take together, from 1000 to 65536. */
        @WithDefault("8000")
        int maxBytes();

        /** Regular expressions for what to mask in the messages, besides passwords and tokens, which are masked anyway. */
        Optional<List<String>> mask();
    }

    /** Health limits for all topics together. */
    interface Health {
        /** The node is degraded while more tasks than this wait in all its topics together. */
        OptionalLong maxTotalQueueSize();
    }

    /** Dev mode. */
    interface Dev {
        /** Whether a node in dev mode gives up its tasks sooner, so that a reload doesn't wait for them. */
        @WithDefault("true")
        boolean fastLifecycle();
    }

    /** Options of a topic. */
    interface Topic {
        /** In which order tasks run. */
        Optional<Ordering> ordering();

        /** What a failed task does to its lane in a singular topic. */
        Optional<LaneBlocking> laneBlocking();

        /** Whether commits wait until Postgres has written them to disk. */
        Optional<Boolean> synchronousCommit();

        /** Tasks run at once on each node. */
        OptionalInt concurrency();

        /** About how many tasks run at once on all nodes together. */
        OptionalInt clusterConcurrency();

        /** For fair topics: the most tasks of one key that run at once on all nodes together. */
        OptionalInt maxConcurrencyPerKey();

        /** Most tasks to claim at once. */
        OptionalInt batchSize();

        /** How often to look for tasks if the node doesn't listen for them. */
        Optional<Duration> pollInterval();

        /** How often to look for tasks also when the node listens for them. */
        Optional<Duration> listeningPollInterval();

        /** How long a handler may run before the task is taken from it, unless it extends that. */
        Optional<Duration> batchDeadline();

        /** A hard limit on one run of a handler, which it can't extend. */
        Optional<Duration> executionTimeout();

        /** Which deployment decides the stored options: that with the highest number. */
        OptionalInt settingsVersion();

        /** Whether the topic is paused when it is new. */
        Optional<Boolean> startPaused();

        /** Whether tasks can be replaced and cancelled by key. */
        Optional<Boolean> replaceable();

        /** Names that the topic had before. */
        Optional<List<String>> aliases();

        /** What happens when a handler fails. */
        Retry retry();

        /** How long finished tasks are kept. */
        Retention retention();

        /** Whether dead letters are tried again. */
        AutoRevive deadLetterAutoRevive();

        /** When the topic is unhealthy. */
        TopicHealth health();
    }

    /** What happens when work fails. */
    interface Retry {
        /** The wait after the first failure. */
        Optional<Duration> initialDelay();

        /** The longest wait. */
        Optional<Duration> maxDelay();

        /** How much longer each wait is than the one before. */
        OptionalDouble multiplier();

        /** How much of each wait is random, from 0 to 1. */
        OptionalDouble jitter();

        /** Most attempts. */
        OptionalInt maxAttempts();

        /** How long to go on trying, in place of a number of attempts. */
        Optional<Duration> budget();

        /** Whether to never give up. */
        Optional<Boolean> forever();
    }

    /** How long finished tasks are kept, in whole days. */
    interface Retention {
        /** Tasks that succeeded. */
        Optional<Duration> succeeded();

        /** Tasks that a handler filtered out. */
        Optional<Duration> filtered();

        /** Tasks that were cancelled. */
        Optional<Duration> cancelled();

        /** Tasks that expired before they ran. */
        Optional<Duration> expired();

        /** Dead letters that were discarded. */
        Optional<Duration> discarded();

        /** Dead letters. By default they are kept until someone revives or discards them. */
        Optional<Duration> deadLetters();
    }

    /** Whether dead letters are tried again. */
    interface AutoRevive {
        /** False turns off what the handler asks for. */
        Optional<Boolean> enabled();

        /** How long after it died a task is tried again. */
        Optional<Duration> after();

        /** How many times. */
        OptionalInt maxRevives();

        /** Whether to go on for ever. */
        Optional<Boolean> forever();
    }

    /** When a topic is unhealthy. */
    interface TopicHealth {
        /** False turns off what the handler asks for. */
        Optional<Boolean> enabled();

        /** The share of attempts that may fail, from 0 to 1. */
        OptionalDouble maxFailureRate();

        /** How long the topic may go without a task that succeeds. */
        Optional<Duration> maxIdleTime();

        /** How far back failures count. */
        Optional<Duration> failureWindow();

        /** How many attempts it takes before the failure rate counts. */
        OptionalLong minSamples();

        /** How many tasks may wait. */
        OptionalLong maxQueueSize();
    }

    /** Workflows. */
    interface Workflow {
        /** How often finished runs are deleted. */
        @WithDefault("1h")
        Duration runPruneInterval();

        /** Options of every workflow. */
        WorkflowOverride defaults();

        /** Options by workflow, over its own and {@code defaults}. */
        Map<String, WorkflowOverride> workflows();
    }

    /** Options of a workflow. */
    interface WorkflowOverride {
        /** Runs that go on at once on each node. */
        OptionalInt concurrency();

        /** Most runs to claim at once. */
        OptionalInt batchSize();

        /** Steps of one run at once. */
        OptionalInt stepConcurrency();

        /** How long a run may go on without waiting for anything. */
        Optional<Duration> activationDeadline();

        /** How long finished runs are kept. */
        Optional<Duration> retention();

        /** The version of new runs. */
        OptionalInt version();

        /** How long a business key is taken. */
        Optional<KeyUse> keyUniqueness();

        /** How long, with {@code for-duration}. */
        Optional<Duration> keyUniquenessDuration();

        /** What happens when a step fails. */
        Retry retry();
    }

    /** How long a business key is taken. */
    enum KeyUse {
        /** For as long as the run is kept. */
        FOREVER,
        /** Until the run ends. */
        WHILE_OPEN,
        /** For {@code key-uniqueness-duration}. */
        FOR_DURATION
    }

    /** Feeds. */
    interface Feed {
        /** Whether feeds start with Varde. */
        @WithDefault("true")
        boolean autoStart();

        /** How often new partitions are looked for and old rows are deleted. */
        @WithDefault("1m")
        Duration keeperInterval();

        /** Options of every feed. */
        FeedOverride defaults();

        /** Options by feed, over its own and {@code defaults}. */
        Map<String, FeedOverride> feeds();
    }

    /** Options of a feed. */
    interface FeedOverride {
        /** Entries to read at once. */
        OptionalInt pageSize();

        /** How long to wait when there is nothing to read. */
        Optional<Duration> pollInterval();

        /** Partitions read at once on each node. */
        OptionalInt concurrency();

        /** What to do with an entry whose handling keeps failing. */
        Optional<Poison> poisonPolicy();

        /** Whether the feed is paused when it is new. */
        Optional<Boolean> startPaused();

        /** How long deduplication keys are remembered. */
        Optional<Duration> dedupRetention();

        /** Whether deduplication keys are remembered between runs. */
        Optional<Dedup> dedupScope();

        /** What failing partitions do to the health check. */
        Optional<Effect> healthOnError();

        /** How long a partition may fail before that. */
        Optional<Duration> healthGracePeriod();

        /** Pauses a partition after this many polls in a row have failed. 0 never does. */
        OptionalInt maxConsecutiveFailures();

        /** What a paused feed or partition does to the health check. */
        Optional<Effect> healthOnPause();

        /** How long it may be paused before that. */
        Optional<Duration> pauseGracePeriod();

        /** The wait after a failed poll. */
        Retry retry();
    }

    /** What to do with an entry whose handling keeps failing. */
    enum Poison {
        /** Stops there until it succeeds. */
        HALT,
        /** Gives it to {@code FeedHandler.onDeadLetter} and goes on. */
        DEAD_LETTER
    }

    /** How long deduplication keys are remembered. */
    enum Dedup {
        /** For {@code dedup-retention}. */
        PERSISTENT,
        /** For one pass. */
        RUN
    }

    /** What trouble does to the health check. */
    enum Effect {
        /** The check is down. */
        DOWN,
        /** The check says so, and is up. */
        DEGRADED,
        /** Nothing. */
        IGNORE
    }

    /** Schedules. */
    interface Recurring {
        /** Whether to delete schedules that this application doesn't have. */
        @WithDefault("false")
        boolean pruneUnregistered();
    }

    /** Metrics. */
    interface Metrics {
        /** Whether to have gauges of queues, feeds and workflows, which take a query now and then. */
        @WithDefault("true")
        boolean queueGaugesEnabled();

        /** How often they are refreshed. */
        @WithDefault("10s")
        Duration queueRefreshInterval();

        /** How long that query may take. */
        @WithDefault("5s")
        Duration queueQueryTimeout();

        /** How much longer to wait after a slow or failed query. */
        @WithDefault("4.0")
        double queueBackoffFactor();

        /** The longest wait. By default 5 min, or queue-refresh-interval if that is longer. */
        Optional<Duration> queueMaxRefreshInterval();
    }

    /** The dashboard. */
    interface Ui {
        /** Who may use it. */
        @WithDefault("auto")
        UiMode mode();

        /** Roles that may change things. Others who are signed in may look, but don't see payloads. */
        Optional<List<String>> operatorRoles();

        /** Whether it has a server of its own on {@code host} and {@code port}, as it has without {@code quarkus-vertx-http}. */
        @WithDefault("false")
        boolean standalone();

        /** The address its own server listens on. */
        @WithDefault("127.0.0.1")
        String host();

        /** The port its own server listens on. */
        @WithDefault("8085")
        int port();

        /** Further hosts its own server is opened at, which it needs behind a proxy. */
        Optional<List<String>> allowedHosts();

        /** How long a request may take. */
        @WithDefault("30s")
        Duration requestTimeout();

        /** Requests served at once. */
        @WithDefault("8")
        int maxConcurrentRequests();

        /** Whether those who see payloads may export them as they are. */
        @WithDefault("false")
        boolean allowUnredactedRepro();
    }

    /** Who may use the dashboard. */
    enum UiMode {
        /** {@code dev} in dev mode, else {@code protected}. */
        AUTO,
        /** Everyone, and they may change things. */
        DEV,
        /** Those who are signed in. */
        PROTECTED
    }

    /** The admin REST API. */
    interface Admin {
        /** How long a query may take. */
        @WithDefault("10s")
        Duration queryTimeout();
    }
}
