package io.github.khopland.varde.ui;

import com.microsoft.playwright.Browser;
import com.microsoft.playwright.BrowserContext;
import com.microsoft.playwright.Dialog;
import com.microsoft.playwright.Locator;
import com.microsoft.playwright.Page;
import com.microsoft.playwright.Route;
import com.microsoft.playwright.options.AriaRole;
import com.microsoft.playwright.options.RequestOptions;
import com.microsoft.playwright.options.ScreenshotAnimations;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import org.jspecify.annotations.Nullable;

import static com.microsoft.playwright.assertions.PlaywrightAssertions.assertThat;

/** Someone with the dashboard open in a browser of their own. Keeps what it asked the server for and what went wrong in it. */
final class Visitor implements AutoCloseable {

    /** Something the dashboard asked the server for, and the answer. */
    record Call(String method, String path, int status, String body) {
        boolean changes() {
            return !method.equals("GET");
        }
    }

    private static final Path SCREENSHOTS = Path.of("target", "browser");

    final Page page;
    final List<Call> calls = new ArrayList<>();
    /** What the browser complained about: scripts that failed, and requests that were blocked or refused. */
    final List<String> complaints = new ArrayList<>();

    private final Locator dialog;
    private final BrowserContext context;
    private final String name;
    private final @Nullable String user;

    Visitor(Browser browser, VardeUiServer server, String name) {
        this(browser, server, name, null);
    }

    Visitor(Browser browser, VardeUiServer server, String name, @Nullable String user) {
        this.name = name;
        this.user = user;
        Browser.NewContextOptions options = new Browser.NewContextOptions()
            .setBaseURL("http://127.0.0.1:" + server.port()).setViewportSize(1440, 900)
            .setPermissions(List.of("clipboard-write"));
        if (user != null) {
            options.setExtraHTTPHeaders(Map.of("X-Forwarded-User", user));
        }
        context = browser.newContext(options);
        context.setDefaultTimeout(10_000);
        page = context.newPage();
        dialog = page.getByRole(AriaRole.DIALOG);
        page.onConsoleMessage(message -> {
            if (message.type().equals("error")) {
                complaints.add(message.text());
            }
        });
        page.onPageError(complaints::add);
        page.onDialog(Dialog::accept);
        page.route("**/api/**", this::pass);
        page.navigate("/");
        if (user != null) {
            page.getByLabel("Auto-refresh interval").selectOption("Paused");
            assertThat(main().getByText("Loading")).hasCount(0);
            assertThat(page.locator("aside")).containsText("1 live node");
            calls.clear();
            complaints.clear();
        }
    }

    private void pass(Route route) {
        var answer = route.fetch();
        String path = route.request().url().replaceFirst("^https?://[^/]+", "");
        calls.add(new Call(route.request().method(), path, answer.status(), answer.text()));
        route.fulfill(new Route.FulfillOptions().setResponse(answer));
    }

    /** Goes to a page by its link in the menu, and waits for something that it shows. */
    Visitor open(String link, String shown) {
        page.locator("nav").getByRole(AriaRole.LINK, new Locator.GetByRoleOptions().setName(Pattern.compile("^" + link + "\\b"))).click();
        assertThat(main().getByText(shown).first()).isVisible();
        return this;
    }

    Locator main() {
        return page.locator("main");
    }

    /** The drawer or dialog that is open. */
    Locator dialog() {
        return dialog;
    }

    Locator button(String label) {
        return page.getByRole(AriaRole.BUTTON, new Page.GetByRoleOptions().setName(label).setExact(true));
    }

    /** The button of the row in a table that has the text. */
    Locator button(String row, String label) {
        return main().getByRole(AriaRole.ROW).filter(new Locator.FilterOptions().setHasText(row))
            .getByRole(AriaRole.BUTTON, new Locator.GetByRoleOptions().setName(label).setExact(true));
    }

    /** Does nothing if there is none. */
    void closeDialog() {
        if (dialog.count() > 0) {
            page.keyboard().press("Escape");
        }
        assertThat(dialog).hasCount(0);
    }

    /** Keeps what is on the screen in {@code target/browser}. */
    void screenshot(String of) {
        page.screenshot(new Page.ScreenshotOptions()
            .setAnimations(ScreenshotAnimations.DISABLED).setPath(SCREENSHOTS.resolve(name + "-" + of + ".png")));
    }

    /** Lets the page do what a click has started, up to the requests it sends. */
    void settle() {
        page.evaluate("() => new Promise(done => setTimeout(done))");
    }

    /** Sends what somebody else's dashboard has sent, past the dashboard, and gives the status. */
    int sendAgain(Call change) {
        RequestOptions options = RequestOptions.create().setMethod(change.method())
            .setHeader("X-Varde-Csrf", "1");
        if (user != null) {
            options.setHeader("X-Forwarded-User", user);
        }
        return context.request().fetch(change.path(), options).status();
    }

    @Override
    public void close() {
        screenshot("at-the-end");
        context.close();
    }
}
