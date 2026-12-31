package io.github.khopland.varde.spring;

import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.ui.VardeUi;

import jakarta.servlet.Filter;
import jakarta.servlet.http.Cookie;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.csrf.CookieCsrfTokenRepository;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.filter.ForwardedHeaderFilter;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

/**
 * The embedded dashboard behind the real filters of Spring. Which of the two tokens Spring Security takes depends on how
 * the application sets it up, so the dashboard's client (see {@code getCsrfToken} in {@code shared.ts}) has to choose.
 */
class VardeUiSpringSecurityTest {

    private static final String CHANGE = "/varde/api/topics/none/pause";

    private static EmbeddedVardePostgres.TestDatabase database;

    @BeforeAll
    static void startDb() {
        database = EmbeddedVardePostgres.createDatabase();
    }

    @AfterAll
    static void stopDb() {
        database.close();
    }

    private static WebApplicationContextRunner runner(Class<?>... configurations) {
        return new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeUiAutoConfiguration.class))
            .withUserConfiguration(Mvc.class)
            .withUserConfiguration(configurations)
            .withPropertyValues("varde.auto-start=false", "varde.ui.enabled=true", "varde.ui.mode=dev")
            .withBean(DataSource.class, () -> database.dataSource(), bd -> bd.setDestroyMethodName(""));
    }

    @Test
    void aTokenInTheSessionIsTakenFromThePage() {
        runner(SessionCsrf.class).run(ctx -> {
            MockMvc mvc = secured(ctx.getBean("springSecurityFilterChain", Filter.class), ctx);
            Page page = open(mvc);

            assertThat(page.header()).isEqualTo("X-CSRF-TOKEN");
            assertThat(page.cookie()).isNull();
            assertThat(change(mvc, page, page.token())).isEqualTo(200);
            assertThat(change(mvc, page, "wrong")).isEqualTo(403);
        });
    }

    @Test
    void theSpaSetupTakesTheCookieAndRefusesTheTokenOfThePage() {
        runner(SpaCsrf.class).run(ctx -> {
            MockMvc mvc = secured(ctx.getBean("springSecurityFilterChain", Filter.class), ctx);
            Page page = open(mvc);

            assertThat(page.header()).isEqualTo("X-XSRF-TOKEN");
            assertThat(page.cookie()).isNotNull();
            assertThat(change(mvc, page, page.cookie().getValue())).isEqualTo(200);
            assertThat(change(mvc, page, page.token())).isEqualTo(403);
        });
    }

    /** The client can't tell this setup from the one above, so it tries the cookie first and then the page's token. */
    @Test
    void aCookieWithTheDefaultHandlerTakesTheTokenOfThePageAndRefusesTheCookie() {
        runner(CookieCsrf.class).run(ctx -> {
            MockMvc mvc = secured(ctx.getBean("springSecurityFilterChain", Filter.class), ctx);
            Page page = open(mvc);

            assertThat(page.header()).isEqualTo("X-XSRF-TOKEN");
            assertThat(page.cookie()).isNotNull();
            assertThat(change(mvc, page, page.cookie().getValue())).isEqualTo(403);
            assertThat(change(mvc, page, page.token())).isEqualTo(200);
        });
    }

    @Test
    void aProxyThatRewritesTheHostIsFollowedThroughItsForwardedHeaders() {
        runner().run(ctx -> {
            MockMvc mvc = MockMvcBuilders.webAppContextSetup(ctx).addFilters(new ForwardedHeaderFilter()).build();

            assertThat(forwarded(mvc, "https://app.example", null)).isEqualTo(200);
            assertThat(forwarded(mvc, "https://evil.example", null)).isEqualTo(403);
            assertThat(forwarded(mvc, "http://app.example", null)).isEqualTo(403);
        });
    }

    /** What an application does by default: it doesn't read the forwarded headers. */
    @Test
    void behindAProxyThatHidesTheHostTheBrowserSaysThatTheRequestIsItsOwn() {
        runner().run(ctx -> {
            MockMvc mvc = MockMvcBuilders.webAppContextSetup(ctx).build();

            assertThat(forwarded(mvc, "https://app.example", "same-origin")).isEqualTo(200);
            assertThat(forwarded(mvc, "https://app.example", "same-site")).isEqualTo(403);
            assertThat(forwarded(mvc, "https://evil.example", "cross-site")).isEqualTo(403);
            assertThat(forwarded(mvc, "https://app.example", null)).as("nothing tells the hosts apart").isEqualTo(403);
        });
    }

    @Test
    void aForwardedPrefixCannotAddMarkupToThePage() {
        runner().run(ctx -> {
            MockMvc mvc = MockMvcBuilders.webAppContextSetup(ctx).addFilters(new ForwardedHeaderFilter()).build();
            MockHttpServletResponse page = mvc.perform(get("/varde")
                .header("X-Forwarded-Prefix", "/x\"><script>alert(1)</script>")).andReturn().getResponse();

            assertThat(page.getStatus()).isEqualTo(200);
            assertThat(page.getContentAsString()).doesNotContain("<script>alert(1)");
        });
    }

    private static MockMvc secured(Filter security, org.springframework.web.context.WebApplicationContext ctx) {
        return MockMvcBuilders.webAppContextSetup(ctx).addFilters(security).build();
    }

    private record Page(String header, String token, Cookie cookie, MockHttpSession session) {}

    private static Page open(MockMvc mvc) throws Exception {
        MvcResult result = mvc.perform(get("/varde")).andReturn();
        String html = result.getResponse().getContentAsString();
        assertThat(result.getResponse().getStatus()).isEqualTo(200);
        return new Page(meta(html, "_csrf_header"), meta(html, "_csrf"), result.getResponse().getCookie("XSRF-TOKEN"),
            (MockHttpSession) result.getRequest().getSession(false));
    }

    private static String meta(String html, String name) {
        Matcher tag = Pattern.compile("<meta name=\"" + name + "\" content=\"([^\"]*)\"").matcher(html);
        assertThat(tag.find()).as("the page has a %s tag", name).isTrue();
        return tag.group(1);
    }

    private static int change(MockMvc mvc, Page page, String token) throws Exception {
        MockHttpServletRequestBuilder request = post(CHANGE).header(VardeUi.CSRF_HEADER, "1").header(page.header(), token);
        if (page.cookie() != null) {
            request.cookie(page.cookie());
        }
        if (page.session() != null) {
            request.session(page.session());
        }
        return mvc.perform(request).andReturn().getResponse().getStatus();
    }

    private static int forwarded(MockMvc mvc, String origin, @Nullable String fetchSite) throws Exception {
        MockHttpServletRequestBuilder request = post(CHANGE).header(VardeUi.CSRF_HEADER, "1").header("Host", "backend:8080")
            .header("X-Forwarded-Host", "app.example").header("X-Forwarded-Proto", "https").header("Origin", origin);
        if (fetchSite != null) {
            request.header("Sec-Fetch-Site", fetchSite);
        }
        return mvc.perform(request).andReturn().getResponse().getStatus();
    }

    // None of these has @Configuration, or the applications of other tests would find it

    @EnableWebMvc
    static class Mvc {}

    @EnableWebSecurity
    static class SessionCsrf {
        @Bean
        SecurityFilterChain security(HttpSecurity http) throws Exception {
            return http.csrf(_ -> {}).build();
        }
    }

    @EnableWebSecurity
    static class SpaCsrf {
        @Bean
        SecurityFilterChain security(HttpSecurity http) throws Exception {
            return http.csrf(csrf -> csrf.spa()).build();
        }
    }

    @EnableWebSecurity
    static class CookieCsrf {
        @Bean
        SecurityFilterChain security(HttpSecurity http) throws Exception {
            return http.csrf(csrf -> csrf.csrfTokenRepository(CookieCsrfTokenRepository.withHttpOnlyFalse())).build();
        }
    }
}
