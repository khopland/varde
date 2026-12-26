package io.github.khopland.varde.micrometer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedObserver;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.resilience.AdaptiveConcurrency;
import io.github.khopland.varde.resilience.CircuitBreaker;
import io.github.khopland.varde.resilience.DeadLetterGuard;
import io.github.khopland.varde.resilience.PrioritizingTaskLimiter;
import io.github.khopland.varde.resilience.RateLimit;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowObserver;

import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** The dashboard, the alerts and the docs may only use meters and tags that there are. */
class MonitoringFilesTest {

    private static final Pattern SERIES = Pattern.compile("\\b(varde_\\w+)(?:\\{([^}]*)})?");
    private static final Pattern MATCHER = Pattern.compile("(\\w+)=~?\\\\?\"([^\"\\\\]*)");
    private static final Pattern GROUPING = Pattern.compile("\\bby \\(([^)]*)\\)");
    private static final Pattern METER = Pattern.compile("`(varde\\.[a-z_.]+?)(\\.\\*)?`");
    /** What Prometheus adds to each series. */
    private static final Set<String> TARGET_LABELS = Set.of("job", "instance");

    @VardeName("mail")
    static final class MailHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.retryPolicy(RetryPolicy.none());
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.deadLetter(new IllegalStateException(task.payload()));
        }
    }

    @VardeName("numbers")
    static final class NumbersFeed implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return new NumbersSource();
        }

        @Override
        public void onEntry(String entry, FeedContext context) {}
    }

    private static final class NumbersSource implements CursorSource<String, Long>, Lag<Long> {
        @Override
        public CursorCodec<Long> cursors() {
            return CursorCodec.number();
        }

        @Override
        public Long beginning(String partition) {
            return 0L;
        }

        @Override
        public Page<String, Long> read(String partition, Long cursor, int max) {
            return Page.empty(cursor);
        }

        @Override
        public long behind(String partition, Long cursor) {
            return 7;
        }
    }

    @VardeName("greet")
    static final class GreetWorkflow implements WorkflowHandler<String, String> {
        @Override
        public Workflow<String, String> workflow(Workflow.Builder<String, String> steps) {
            return steps.step("say", String.class, (run, _) -> "hi " + run.input()).returns(String.class);
        }
    }

    private final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final MicrometerVardeObserver observer = new MicrometerVardeObserver(registry);
    private final VardeFeeds feeds = VardeFeeds.builder().autoStart(false).handler(new NumbersFeed()).build();
    private final VardeWorkflows workflows = VardeWorkflows.of(new GreetWorkflow());

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing()
        .configure(b -> b.configure(feeds).configure(workflows).handler(new MailHandler()).observer(observer));

    private String scraped = "";

    @BeforeEach
    void recordEverything() {
        ext.varde().push(MailHandler.class, "m-1", "hello");
        ext.tester().drain(MailHandler.class);
        observer.onHeartbeat(false, Duration.ofMillis(1));

        MicrometerFeedObserver feedObserver = new MicrometerFeedObserver(registry);
        for (FeedObserver.PollOutcome outcome : FeedObserver.PollOutcome.values()) {
            feedObserver.onPollCompleted(new FeedObserver.Poll("numbers", "0", false, outcome, 1, 1, 1, 1, 1));
        }
        MicrometerWorkflowObserver workflowObserver = new MicrometerWorkflowObserver(registry);
        workflowObserver.onStepCompleted("greet", new UUID(0, 1), "say", WorkflowObserver.StepOutcome.SUCCEEDED, 1);
        workflowObserver.onActivationCompleted("greet", new UUID(0, 1), 1, WorkflowObserver.ActivationOutcome.COMPLETED, 1);
        MicrometerSchedulerObserver schedulerObserver = new MicrometerSchedulerObserver(registry);
        schedulerObserver.onFired("nightly", "mail", false, 1);
        schedulerObserver.onFireFailed("nightly", "mail", new IllegalStateException("boom"), 1);
        CircuitBreaker breaker = CircuitBreaker.builder().name("payments").build();
        new VardeResilienceMetrics(List.of(breaker), List.of(RateLimit.builder(1, Duration.ofSeconds(1)).name("slow").build()),
            List.of(PrioritizingTaskLimiter.builder(1).name("few").build()), List.of(DeadLetterGuard.builder().build()),
            List.of(AdaptiveConcurrency.builder().targetLatency(Duration.ofSeconds(1)).build())).bindTo(registry);
        breaker.forceOpen("mail");

        workflows.start(GreetWorkflow.class, "k-1", "Ada");
        feeds.start();
        try (VardeQueueMetrics queue = VardeQueueMetrics.builder(ext.varde()).build();
             VardeFeedMetrics feed = new VardeFeedMetrics(feeds);
             VardeWorkflowMetrics workflow = new VardeWorkflowMetrics(workflows)) {
            queue.bindTo(registry);
            feed.bindTo(registry);
            workflow.bindTo(registry);
            queue.refreshNow();
            feed.refreshNow();
            workflow.refreshNow();
            scraped = registry.scrape();
        }
    }

    @Test
    void theGrafanaDashboardOnlyAsksForWhatIsThere() throws IOException {
        assertKnown("grafana-dashboard.json", 25);
    }

    @Test
    void theAlertsOnlyAskForWhatIsThere() throws IOException {
        assertKnown("prometheus-alerts.yml", 8);
    }

    @Test
    void theDocsNameTheMetersAsTheyAre() throws IOException {
        Set<String> meters = registry.getMeters().stream().map(meter -> meter.getId().getName()).collect(Collectors.toSet());
        String docs = Files.readString(Path.of("../docs/operations.md"));
        String table = docs.substring(docs.indexOf("| Meter |"), docs.indexOf("\n\n", docs.indexOf("| Meter |")));
        List<MatchResult> named = METER.matcher(table).results().toList();
        assertThat(named).hasSizeGreaterThan(20);
        assertThat(named).allSatisfy(meter -> {
            String name = meter.group(1);
            assertThat(meters).as(name)
                .anyMatch(known -> meter.group(2) == null ? known.equals(name) : known.startsWith(name + "."));
        });
    }

    /** Checks the names of series, the tags they are filtered by with their values, and the tags they are grouped by. */
    private void assertKnown(String file, int atLeast) throws IOException {
        String text = Files.readString(Path.of("../monitoring", file));
        List<MatchResult> series = SERIES.matcher(text).results().toList();
        Set<String> names = series.stream().map(match -> match.group(1)).collect(Collectors.toSet());
        assertThat(names).hasSizeGreaterThanOrEqualTo(atLeast);
        assertThat(series).allSatisfy(match -> {
            List<String> samples = scraped.lines()
                .filter(line -> line.startsWith(match.group(1) + "{") || line.startsWith(match.group(1) + " ")).toList();
            assertThat(samples).as(match.group(1)).isNotEmpty();
            if (match.group(2) != null) {
                MATCHER.matcher(match.group(2)).results().filter(tag -> !TARGET_LABELS.contains(tag.group(1))).forEach(tag ->
                    assertThat(samples).as(match.group()).anyMatch(sample -> sample.contains(tag.group(1) + "=\"")
                        && (tag.group(2).startsWith("$") || sample.contains(tag.group(1) + "=\"" + tag.group(2) + "\""))));
            }
        });
        Set<String> grouped = new HashSet<>();
        GROUPING.matcher(text).results().forEach(match -> grouped.addAll(List.of(match.group(1).split(", ", -1))));
        assertThat(grouped).allSatisfy(tag -> assertThat(TARGET_LABELS.contains(tag) || scraped.contains(tag + "=\"")).as(tag).isTrue());
    }
}
