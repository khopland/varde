package io.github.khopland.varde.ui;

import com.microsoft.playwright.Browser;
import com.microsoft.playwright.Locator;
import com.microsoft.playwright.Page;
import com.microsoft.playwright.Playwright;
import com.microsoft.playwright.options.AriaRole;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.test.MemoryFeed;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.VardeScheduler;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.Workflow;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.workflow.WorkflowOptions;
import io.github.khopland.varde.workflow.WorkflowTester;
import io.github.khopland.varde.ui.Visitor.Call;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The built dashboard in a browser, against a real server and database: {@code mvn verify -Pbrowser -pl varde-ui -am}.
 * Screenshots end up in {@code target/browser}.
 */
class DashboardBrowserTest {

    /** Is in every payload, and nowhere else. */
    private static final String SECRET = "4111-1111";

    /** The pages by their link in the menu, with something that each shows when it has loaded. */
    private static final Map<String, String> PAGES = new LinkedHashMap<>();

    static {
        PAGES.put("Overview", "charge");
        PAGES.put("Diagnosis", "The topic is paused by anna: the ERP is down");
        PAGES.put("Topics", "ship");
        PAGES.put("Tasks", "order-1");
        PAGES.put("Task lineage", "Recent trees:");
        PAGES.put("Flows", "Execution graph");
        PAGES.put("Feeds", "1 partition(s)");
        PAGES.put("Schedules", "nightly-report");
        PAGES.put("Batches", "import-1");
        PAGES.put("Cluster", "Postgres health");
    }

    @VardeName("charge")
    private static final class ChargeHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.retryPolicy(RetryPolicy.none());
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.deadLetter(new IllegalStateException("the card was refused"));
        }
    }

    @VardeName("ship")
    private static final class ShipHandler implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @VardeName("bank")
    private static final class BankFeed implements FeedHandler<String> {
        private final MemoryFeed<String> payments = MemoryFeed.of();

        @Override
        public FeedSource source() {
            return payments;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.pollInterval(Duration.ofHours(1));
        }

        @Override
        public void onEntry(String entry, FeedContext context) {}
    }

    @VardeName("approved")
    private record Approved(String by) {}

    @VardeName("refund")
    private static final class RefundWorkflow implements WorkflowHandler<String, String> {
        @Override
        public void configure(WorkflowOptions.Builder options) {
            options.retryPolicy(RetryPolicy.none());
        }

        @Override
        public Workflow<String, String> workflow(Workflow.Builder<String, String> steps) {
            return steps
                .step("look up", String.class, (run, _) -> "card " + run.input())
                .await("approval", Approved.class)
                .returns((_, _) -> "done");
        }
    }

    private static Playwright playwright;
    private static Browser browser;

    private final BankFeed bank = new BankFeed();
    private final VardeFeeds feeds = VardeFeeds.builder().handler(bank).build();
    private final VardeWorkflows flows = VardeWorkflows.builder().handlers(new RefundWorkflow()).build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing()
        .configure(b -> b.configure(feeds).configure(flows).handler(new ChargeHandler()).handler(new ShipHandler()));

    private VardeUiServer server;

    @BeforeAll
    static void startBrowser() {
        // The profile has installed the one that is needed; left to itself, Playwright gets every browser there is
        playwright = Playwright.create(new Playwright.CreateOptions().setEnv(Map.of("PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD", "1")));
        browser = playwright.chromium().launch();
    }

    @AfterAll
    static void closeBrowser() {
        playwright.close();
    }

    /** Something for every page: a dead letter, a queue that anna has paused, a batch, a workflow, a feed and a schedule. */
    @BeforeEach
    void startServer() throws Exception {
        ext.varde().push(ChargeHandler.class, "card-1", SECRET);
        ext.tester().drainOnly(ChargeHandler.class);
        ext.varde().push(ShipHandler.class, "order-1", SECRET);
        long batch = ext.varde().batches().create("import-1").open();
        ext.varde().push(TaskDraft.of(ShipHandler.class, "order-2", SECRET).toBuilder().batch(batch).build());
        WorkflowTester.of(flows, ext.tester()).drive(flows.start(RefundWorkflow.class, "refund-7", SECRET));
        bank.payments.append(SECRET);
        try (var _ = ext.tester().claimOnly("feed.bank")) {
            ext.tester().awaitIdle();
        }
        try (VardeScheduler scheduler =
                 new VardeScheduler(ext.dataSource(), ext.varde(), PayloadCodecs.builtIn(), () -> Duration.ZERO)) {
            scheduler.register(RecurringSchedule.fixedRate("nightly-report", ShipHandler.class, "report", SECRET, Duration.ofDays(1)));
        }
        ext.varde().admin().topic(ShipHandler.class).pause("the ERP is down", "anna");
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("UPDATE " + ext.varde().schema() + ".run_queue SET run_at = run_at - interval '5 minutes'");
        }

        server = VardeUiServer.builder(ext.varde(), ext.dataSource()).port(0).workflows(flows).feeds(feeds).users(request ->
            switch (request.getRequestHeaders().getFirst("X-Forwarded-User")) {
                case "kari" -> UiUser.operator("kari");
                case "bob" -> UiUser.viewer("bob");
                case null, default -> null;
            }).build();
        server.start();
    }

    @AfterEach
    void closeServer() {
        server.close();
    }

    private Visitor kari() {
        return new Visitor(browser, server, "operator", "kari");
    }

    private Visitor bob() {
        return new Visitor(browser, server, "viewer", "bob");
    }

    /** Everything in the database but what a node writes about itself, to see whether any of it has changed. */
    private String database() throws SQLException {
        StringBuilder rows = new StringBuilder();
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            List<String> tables = new ArrayList<>();
            try (ResultSet rs = st.executeQuery("SELECT table_name FROM information_schema.tables WHERE table_schema = '"
                + ext.varde().schema() + "' AND table_name NOT IN ('node', 'topic_stats') ORDER BY 1")) {
                while (rs.next()) {
                    tables.add(rs.getString(1));
                }
            }
            for (String table : tables) {
                try (ResultSet rs = st.executeQuery("SELECT string_agg(t::text, E'\\n' ORDER BY t::text) FROM "
                    + ext.varde().schema() + "." + table + " t")) {
                    rs.next();
                    rows.append(table).append('\n').append(rs.getString(1)).append('\n');
                }
            }
        }
        return rows.toString();
    }

    private static List<Call> changes(Visitor visitor) {
        return visitor.calls.stream().filter(Call::changes).toList();
    }

    @Test
    void anOperatorOpensEveryPageAndSeesPayloads() {
        try (Visitor kari = kari()) {
            PAGES.forEach((link, shown) -> kari.open(link, shown).screenshot(link));

            kari.open("Overview", "the card was refused").main().getByText("the card was refused").click();
            assertThat(kari.dialog()).containsText(SECRET);
            kari.closeDialog();
            kari.open("Flows", "Execution graph").page.getByRole(AriaRole.TAB, new Page.GetByRoleOptions().setName("Timeline")).click();
            kari.main().getByRole(AriaRole.BUTTON, new Locator.GetByRoleOptions().setName("look up")).click();
            assertThat(kari.main().getByText("card " + SECRET)).isVisible();
            kari.open("Feeds", "1 partition(s)").button("Peek entries").click();
            kari.button("Beginning").click();
            assertThat(kari.dialog()).containsText(SECRET);

            assertThat(kari.complaints).isEmpty();
            assertThat(kari.calls).allMatch(call -> call.status() == 200);
        }
    }

    /** Presses whatever can be pressed, so that a button nobody thought of is found too. */
    @Test
    void aViewerOpensEveryPageButSeesNoPayloadsAndHasNoButtonThatChangesAnything() throws Exception {
        String before = database();
        try (Visitor bob = bob()) {
            bob.button("Toggle theme").click();
            PAGES.forEach((link, shown) -> {
                bob.open(link, shown).screenshot(link);
                // By way of another page, because buttons may have changed this one
                pressAll(bob, bob.main(), () -> bob.open(link.equals("Cluster") ? "Batches" : "Cluster", "").open(link, shown));
            });
            Runnable openTask = () -> bob.open("Tasks", "order-1").main().getByText("order-1").click();
            openTask.run();
            assertThat(bob.dialog()).containsText("Not shown to you");
            bob.screenshot("a-task");
            pressAll(bob, bob.dialog(), openTask);

            assertThat(changes(bob)).isEmpty();
            assertThat(bob.calls).hasSizeGreaterThan(50).allMatch(call -> call.status() == 200)
                .noneMatch(call -> call.body().contains(SECRET));
            assertThat(bob.complaints).isEmpty();
        }
        assertThat(database()).isEqualTo(before);
    }

    /** Presses each button of the page or dialog that {@code open} brings up, and each in a dialog that one of them opens. */
    private static void pressAll(Visitor visitor, Locator shown, Runnable open) {
        // Not those of the library that draws graphs, which come and go as it zooms
        Locator buttons = shown.locator("button:enabled:not(.react-flow__controls-button)");
        Runnable reopen = () -> {
            visitor.closeDialog();
            open.run();
            assertThat(shown.getByText("Loading")).hasCount(0);
        };
        reopen.run();
        for (int i = 0; i < buttons.count(); i++) {
            Locator button = buttons.nth(i);
            button.click();
            visitor.settle();
            if (shown != visitor.dialog() && visitor.dialog().count() > 0) {
                pressAll(visitor, visitor.dialog(), () -> {
                    reopen.run();
                    button.click();
                });
            }
            reopen.run();
        }
        visitor.closeDialog();
    }

    @Test
    void whatAnOperatorChangesIsRefusedToAViewer() throws Exception {
        List<Call> changes;
        try (Visitor kari = kari()) {
            kari.open("Topics", "charge").button("charge", "Pause").click();
            assertThat(kari.button("charge", "Resume")).isVisible();
            kari.button("charge", "Rate limit: Unlimited").click();
            kari.button("Save limit").click();
            assertThat(kari.main()).containsText("25/s (burst 50)");
            kari.button("charge", "Concurrency: From code").click();
            kari.page.getByLabel("On all nodes together, about").fill("12");
            kari.button("Save concurrency").click();
            assertThat(kari.main()).containsText("12 in all");
            kari.screenshot("topics-with-limits");

            kari.open("Tasks", "order-1").main().getByText("order-1").click();
            kari.button("Suspend").click();
            assertThat(kari.button("Resume")).isVisible();
            kari.page.getByRole(AriaRole.TAB, new Page.GetByRoleOptions().setName("History")).click();
            assertThat(kari.dialog()).containsText("By kari");
            kari.screenshot("history-of-a-task");
            kari.closeDialog();

            kari.open("Overview", "the card was refused").main().getByText("the card was refused").click();
            kari.button("Discard").click();
            assertThat(kari.dialog()).containsText("CANCELED");
            kari.closeDialog();

            kari.open("Batches", "import-1").button("import-1", "Cancel").click();
            assertThat(kari.button("import-1", "Cancel")).hasCount(0);
            kari.open("Schedules", "nightly-report").button("nightly-report", "Run now").click();
            assertThat(kari.page.getByText("Ran schedule nightly-report")).isVisible();
            kari.button("nightly-report", "Pause").click();
            assertThat(kari.button("nightly-report", "Resume")).isVisible();
            kari.open("Feeds", "1 partition(s)").button("Pause").click();
            assertThat(kari.button("Resume")).isVisible();
            kari.open("Flows", "Execution graph").button("Terminate").click();
            kari.button("Confirm terminate").click();
            assertThat(kari.main()).containsText("TERMINATED");

            kari.open("Topics", "ship").button("Who did what").click();
            assertThat(kari.dialog()).containsText("the ERP is down");
            kari.screenshot("history");
            changes = changes(kari);
            assertThat(kari.complaints).isEmpty();
        }
        assertThat(changes).hasSize(10).allMatch(call -> call.status() == 200);

        String before = database();
        try (Visitor bob = bob()) {
            for (Call change : changes) {
                assertThat(bob.sendAgain(change)).as(change.path()).isEqualTo(403);
            }
        }
        assertThat(database()).isEqualTo(before);
    }

    /** What the dashboard is for: from the first page to a queue that runs again, without knowing anything about it. */
    @Test
    void theDashboardAloneTellsWhyAQueueStandsStill() {
        try (Visitor kari = kari()) {
            kari.open("Diagnosis", "2 tasks wait on \"ship\"");
            assertThat(kari.main()).containsText("Resume the topic when what it was paused for is over");
            kari.button("Go to topics").click();
            kari.button("ship", "Resume").click();
            assertThat(kari.button("ship", "Pause")).isVisible();
            ext.tester().drainOnly(ShipHandler.class);
            kari.open("Diagnosis", "").button("Check again").click();
            assertThat(kari.main()).containsText("Nothing is wrong");
        }
    }

    @Test
    void whoeverIsNotSignedInSeesNothing() {
        try (Visitor nobody = new Visitor(browser, server, "nobody")) {
            nobody.open("Diagnosis", "The dashboard's server did not answer");
            assertThat(nobody.calls).isNotEmpty().allMatch(call -> call.status() == 403);
        }
    }
}
