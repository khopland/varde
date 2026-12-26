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
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpServletRequest;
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
