package io.github.khopland.varde.spring;

import java.lang.classfile.ClassFile;
import java.lang.constant.ClassDesc;
import java.nio.charset.StandardCharsets;
import javax.sql.DataSource;

import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.ui.UiUser;
import io.github.khopland.varde.ui.VardeUi;
import io.github.khopland.varde.ui.VardeUiServer;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.security.web.csrf.DefaultCsrfToken;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Verifies embedded Spring MVC dashboard auto-configuration, DevTools-based auto-enable / mode defaults,
 * fail-closed protected mode, custom {@link VardeUiUserResolver} hooks, and standalone fallback.
 */
class VardeUiAutoConfigurationTest {

    private static EmbeddedVardePostgres.TestDatabase database;

    @BeforeAll
    static void startDb() {
        database = EmbeddedVardePostgres.createDatabase();
    }

    @AfterAll
    static void stopDb() {
        database.close();
    }

    private WebApplicationContextRunner webRunner() {
        return new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeAutoConfiguration.class,
                VardeUiAutoConfiguration.class
            ))
            .withPropertyValues("varde.auto-start=false")
            .withBean(DataSource.class, () -> database.dataSource(), bd -> bd.setDestroyMethodName(""));
    }

    @Test
    void disabledByDefaultWhenDevToolsIsAbsent() {
        webRunner().run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx).doesNotHaveBean(VardeUi.class);
            assertThat(ctx).doesNotHaveBean(VardeUiController.class);
            assertThat(ctx).doesNotHaveBean(VardeUiServer.class);
        });
    }

    @Test
    void autoEnablesInDevModeWhenDevToolsIsPresentAndRespectsExplicitFalse() {
        ClassLoader withDevTools = classLoaderWithPresentClass(VardeUiAutoConfiguration.DEVTOOLS_CLASS);
        webRunner()
            .withClassLoader(withDevTools)
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(VardeUi.class);
                assertThat(ctx).hasSingleBean(VardeUiController.class);
                assertThat(ctx).doesNotHaveBean(VardeUiServer.class);

                VardeUiController controller = ctx.getBean(VardeUiController.class);
                MockHttpServletRequest req = new MockHttpServletRequest("GET", "/varde/api/capabilities");
                ResponseEntity<byte[]> res = controller.handle(req);
                assertThat(res.getStatusCode().value()).isEqualTo(200);
                assertThat(new String(res.getBody(), StandardCharsets.UTF_8))
                    .contains("\"user\":\"dev\"")
                    .contains("\"writable\":true");
            });

        webRunner()
            .withClassLoader(withDevTools)
            .withPropertyValues("varde.ui.enabled=false")
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).doesNotHaveBean(VardeUi.class);
                assertThat(ctx).doesNotHaveBean(VardeUiController.class);
            });
    }

    /** Asks Spring MVC, which has rules of its own for what is a controller. */
    @Test
    void springMvcSendsTheDashboardItsRequests() {
        webRunner()
            .withUserConfiguration(Mvc.class)
            .withPropertyValues("varde.ui.enabled=true", "varde.ui.mode=dev", "varde.ui.path=/admin/queue")
            .run(ctx -> {
                MockMvc mvc = MockMvcBuilders.webAppContextSetup(ctx).build();
                mvc.perform(get("/admin/queue/api/capabilities")).andExpect(status().isOk()).andExpect(jsonPath("$.user").value("dev"));
                mvc.perform(post("/admin/queue/api/topics/none/resume")).andExpect(status().isForbidden()); // no CSRF header
                mvc.perform(get("/varde/api/capabilities")).andExpect(status().isNotFound());
            });
    }

    @EnableWebMvc // no @Configuration, or the applications of other tests would find it
    static class Mvc {}

    @Test
    void protectedModeFailsFastWithoutAuthPackageOrResolver() {
        webRunner()
            .withClassLoader(new FilteredClassLoader("org.springframework.security"))
            .withPropertyValues("varde.ui.enabled=true")
            .run(ctx -> {
                assertThat(ctx).hasFailed();
                assertThat(ctx.getStartupFailure())
                    .rootCause()
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("VardeUiUserResolver")
                    .hasMessageContaining("varde.ui.mode=dev");
            });
    }

    @Test
    void customUserResolverHooksAnyAuthPackageIntoEmbeddedMvcUi() {
        webRunner()
            .withPropertyValues("varde.ui.enabled=true", "varde.ui.path=/admin/queue")
            .withBean(VardeUiUserResolver.class, () -> request -> {
                String who = request.getHeader("X-Auth-User");
                if ("alice".equals(who)) {
                    return UiUser.operator("alice");
                }
                if ("bob".equals(who)) {
                    return UiUser.viewer("bob");
                }
                return null;
            })
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                VardeUiController controller = ctx.getBean(VardeUiController.class);

                // Unauthenticated -> 403
                ResponseEntity<byte[]> unauth = controller.handle(
                    new MockHttpServletRequest("GET", "/admin/queue/api/health"));
                assertThat(unauth.getStatusCode().value()).isEqualTo(403);
                assertThat(unauth.getHeaders().getFirst("X-Frame-Options")).isEqualTo("DENY");

                // Viewer can read, cannot mutate
                MockHttpServletRequest viewerGet = new MockHttpServletRequest("GET", "/admin/queue/api/capabilities");
                viewerGet.addHeader("X-Auth-User", "bob");
                ResponseEntity<byte[]> viewerCaps = controller.handle(viewerGet);
                assertThat(viewerCaps.getStatusCode().value()).isEqualTo(200);
                assertThat(new String(viewerCaps.getBody(), StandardCharsets.UTF_8))
                    .contains("\"user\":\"bob\"")
                    .contains("\"writable\":false")
                    .contains("\"payloads\":false");

                MockHttpServletRequest viewerPost = new MockHttpServletRequest("POST", "/admin/queue/api/topics/none/pause");
                viewerPost.addHeader("X-Auth-User", "bob");
                viewerPost.addHeader(VardeUi.CSRF_HEADER, "1");
                assertThat(controller.handle(viewerPost).getStatusCode().value()).isEqualTo(403);

                // Operator with CSRF can mutate
                MockHttpServletRequest opPost = new MockHttpServletRequest("POST", "/admin/queue/api/topics/none/pause");
                opPost.addHeader("X-Auth-User", "alice");
                opPost.addHeader(VardeUi.CSRF_HEADER, "1");
                ResponseEntity<byte[]> opRes = controller.handle(opPost);
                assertThat(opRes.getStatusCode().value()).isEqualTo(200);
                assertThat(new String(opRes.getBody(), StandardCharsets.UTF_8)).contains("\"paused\":false");
            });
    }

    @Test
    void protectedModeWithSpringSecurityMapsPrincipalAndOperatorRoles() {
        ClassLoader withSpringSecurity = classLoaderWithPresentClass(VardeUiAutoConfiguration.SPRING_SECURITY_CLASS);
        webRunner()
            .withClassLoader(withSpringSecurity)
            .withPropertyValues("varde.ui.enabled=true", "varde.ui.operator-roles=VARDE_ADMIN")
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                VardeUiController controller = ctx.getBean(VardeUiController.class);

                // No Principal -> refused
                assertThat(controller.handle(new MockHttpServletRequest("GET", "/varde/api/health"))
                    .getStatusCode().value()).isEqualTo(403);

                // Authenticated Principal without operator role -> viewer
                MockHttpServletRequest viewerReq = new MockHttpServletRequest("GET", "/varde/api/capabilities");
                viewerReq.setUserPrincipal(() -> "kari");
                ResponseEntity<byte[]> viewerRes = controller.handle(viewerReq);
                assertThat(viewerRes.getStatusCode().value()).isEqualTo(200);
                assertThat(new String(viewerRes.getBody(), StandardCharsets.UTF_8))
                    .contains("\"user\":\"kari\"")
                    .contains("\"writable\":false");

                // Authenticated Principal with matching role -> operator
                MockHttpServletRequest adminReq = new MockHttpServletRequest("GET", "/varde/api/capabilities");
                adminReq.setUserPrincipal(() -> "ola");
                adminReq.addUserRole("VARDE_ADMIN");
                ResponseEntity<byte[]> adminRes = controller.handle(adminReq);
                assertThat(adminRes.getStatusCode().value()).isEqualTo(200);
                assertThat(new String(adminRes.getBody(), StandardCharsets.UTF_8))
                    .contains("\"user\":\"ola\"")
                    .contains("\"writable\":true");
            });
    }

    @Test
    void standaloneFlagSwitchesToStandaloneServerInWebApp() {
        webRunner()
            .withPropertyValues("varde.ui.enabled=true", "varde.ui.standalone=true", "varde.ui.port=0")
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(VardeUiServer.class);
                assertThat(ctx).doesNotHaveBean(VardeUiController.class);
            });
    }

    @Test
    void embeddedHtmlRewritesAssetsAndBasePathForServletContextPathAndInjectsCsrfMeta() throws Exception {
        webRunner()
            .withPropertyValues("varde.ui.enabled=true", "varde.ui.mode=dev", "varde.ui.path=/varde")
            .run(ctx -> {
                VardeUiController controller = ctx.getBean(VardeUiController.class);

                // Non-empty servlet contextPath rewrites assets and varde-base-path meta without double-prefixing
                MockHttpServletRequest req = new MockHttpServletRequest("GET", "/app/varde");
                req.setContextPath("/app");
                ResponseEntity<byte[]> html = controller.handle(req);
                assertThat(html.getStatusCode().value()).isEqualTo(200);
                String body = new String(html.getBody(), StandardCharsets.UTF_8);
                assertThat(body).contains("<meta name=\"varde-base-path\" content=\"/app/varde\" />");
                assertThat(body).contains("src=\"/app/varde/assets/");
                assertThat(body).doesNotContain("/app/app/");

                // API calls under the same contextPath still resolve cleanly
                MockHttpServletRequest apiReq = new MockHttpServletRequest("GET", "/app/varde/api/capabilities");
                apiReq.setContextPath("/app");
                assertThat(controller.handle(apiReq).getStatusCode().value()).isEqualTo(200);

                // Spring Security CsrfToken attribute injects _csrf and _csrf_header meta tags with Cache-Control: no-store
                MockHttpServletRequest csrfReq = new MockHttpServletRequest("GET", "/app/varde");
                csrfReq.setContextPath("/app");
                csrfReq.setAttribute("_csrf", new DefaultCsrfToken("X-CSRF-TOKEN", "_csrf", "tok-\"123\""));
                ResponseEntity<byte[]> csrfHtml = controller.handle(csrfReq);
                assertThat(csrfHtml.getStatusCode().value()).isEqualTo(200);
                assertThat(csrfHtml.getHeaders().getCacheControl()).isEqualTo("no-store");
                String csrfBody = new String(csrfHtml.getBody(), StandardCharsets.UTF_8);
                assertThat(csrfBody)
                    .contains("<meta name=\"_csrf\" content=\"tok-&quot;123&quot;\" />")
                    .contains("<meta name=\"_csrf_header\" content=\"X-CSRF-TOKEN\" />");

                // Malicious contextPath / X-Forwarded-Prefix is escaped in src/href/meta and protocol-relative // is ignored
                MockHttpServletRequest xssReq = new MockHttpServletRequest("GET", "/x\"><script>alert(1)</script>/varde");
                xssReq.setContextPath("/x\"><script>alert(1)</script>");
                String xssBody = new String(controller.handle(xssReq).getBody(), StandardCharsets.UTF_8);
                assertThat(xssBody).doesNotContain("<script>alert(1)</script>");

                MockHttpServletRequest protoRelReq = new MockHttpServletRequest("GET", "//evil.example/varde");
                protoRelReq.setContextPath("//evil.example");
                String protoRelBody = new String(controller.handle(protoRelReq).getBody(), StandardCharsets.UTF_8);
                assertThat(protoRelBody).doesNotContain("//evil.example");
            });
    }

    @Test
    void embeddedPostRejectsCrossOriginAndCrossSiteFetchMetadata() {
        webRunner()
            .withPropertyValues("varde.ui.enabled=true", "varde.ui.mode=dev")
            .run(ctx -> {
                VardeUiController controller = ctx.getBean(VardeUiController.class);

                MockHttpServletRequest crossSite = new MockHttpServletRequest("POST", "/varde/api/topics/none/pause");
                crossSite.addHeader(VardeUi.CSRF_HEADER, "1");
                crossSite.addHeader("Sec-Fetch-Site", "cross-site");
                assertThat(controller.handle(crossSite).getStatusCode().value()).isEqualTo(403);

                MockHttpServletRequest evilOrigin = new MockHttpServletRequest("POST", "/varde/api/topics/none/pause");
                evilOrigin.addHeader(VardeUi.CSRF_HEADER, "1");
                evilOrigin.addHeader("Host", "app.example");
                evilOrigin.addHeader("Origin", "https://evil.example");
                assertThat(controller.handle(evilOrigin).getStatusCode().value()).isEqualTo(403);

                MockHttpServletRequest downgradedOrigin = new MockHttpServletRequest("POST", "/varde/api/topics/none/pause");
                downgradedOrigin.setSecure(true);
                downgradedOrigin.addHeader(VardeUi.CSRF_HEADER, "1");
                downgradedOrigin.addHeader("Host", "app.example");
                downgradedOrigin.addHeader("Origin", "http://app.example");
                assertThat(controller.handle(downgradedOrigin).getStatusCode().value()).isEqualTo(403);

                MockHttpServletRequest sameOrigin = new MockHttpServletRequest("POST", "/varde/api/topics/none/pause");
                sameOrigin.setSecure(true);
                sameOrigin.addHeader(VardeUi.CSRF_HEADER, "1");
                sameOrigin.addHeader("Host", "app.example");
                sameOrigin.addHeader("Origin", "https://app.example");
                sameOrigin.addHeader("Sec-Fetch-Site", "same-origin");
                assertThat(controller.handle(sameOrigin).getStatusCode().value()).isEqualTo(200);

                // Underscore hostnames (e.g. Docker Compose service names) are accepted
                MockHttpServletRequest underscoreHost = new MockHttpServletRequest("POST", "/varde/api/topics/none/pause");
                underscoreHost.addHeader(VardeUi.CSRF_HEADER, "1");
                underscoreHost.addHeader("Host", "my_app:8080");
                underscoreHost.addHeader("Origin", "http://my_app:8080");
                assertThat(controller.handle(underscoreHost).getStatusCode().value()).isEqualTo(200);
            });
    }

    /** ClassLoader that defines an empty class named {@code presentClassName} for {@code ClassUtils.isPresent} checks. */
    private static ClassLoader classLoaderWithPresentClass(String presentClassName) {
        byte[] bytes = ClassFile.of().build(ClassDesc.of(presentClassName), _ -> {});
        return new ClassLoader(VardeUiAutoConfigurationTest.class.getClassLoader()) {
            @Override
            protected Class<?> findClass(String name) throws ClassNotFoundException {
                if (presentClassName.equals(name)) {
                    return defineClass(name, bytes, 0, bytes.length);
                }
                return super.findClass(name);
            }
        };
    }
}
