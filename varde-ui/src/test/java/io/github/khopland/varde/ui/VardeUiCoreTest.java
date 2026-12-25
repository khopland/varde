package io.github.khopland.varde.ui;

import java.nio.charset.StandardCharsets;

import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Direct unit tests for the transport-agnostic {@link VardeUi} core. */
class VardeUiCoreTest {

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing();

    @Test
    void normalizesAndValidatesBasePaths() {
        assertThat(VardeUi.normalizeBasePath("")).isEmpty();
        assertThat(VardeUi.normalizeBasePath("/")).isEmpty();
        assertThat(VardeUi.normalizeBasePath("varde")).isEqualTo("/varde");
        assertThat(VardeUi.normalizeBasePath("/varde/")).isEqualTo("/varde");
        assertThat(VardeUi.normalizeBasePath("/admin/varde/")).isEqualTo("/admin/varde");

        assertThatThrownBy(() -> VardeUi.normalizeBasePath("/varde/../etc"))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeUi.normalizeBasePath("/varde\"<script>"))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeUi.normalizeBasePath("/varde//sub"))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rewritesIndexHtmlForSubPathMounts() {
        byte[] raw = """
            <!doctype html>
            <html>
              <head>
                <title>Varde Admin</title>
                <script type="module" crossorigin src="/assets/index-123.js"></script>
                <link rel="stylesheet" crossorigin href="/assets/index-123.css">
              </head>
              <body><div id="root"></div></body>
            </html>
            """.getBytes(StandardCharsets.UTF_8);

        assertThat(VardeUi.rewriteIndexHtml(raw, "")).isSameAs(raw);

        String rewritten = new String(VardeUi.rewriteIndexHtml(raw, "/varde"), StandardCharsets.UTF_8);
        assertThat(rewritten)
            .contains("src=\"/varde/assets/index-123.js\"")
            .contains("href=\"/varde/assets/index-123.css\"")
            .contains("<meta name=\"varde-base-path\" content=\"/varde\" />");
    }

    @Test
    void dispatchesApiAndEnforcesUserAndCsrfWithoutHttpServer() {
        try (VardeUi ui = VardeUi.builder(ext.varde(), ext.dataSource()).basePath("/varde").build()) {
            // Unauthenticated API call is refused
            UiResponse unauth = ui.handle(new UiRequest("GET", "/varde/api/health", null, null, null, false));
            assertThat(unauth.status()).isEqualTo(403);

            // Authenticated viewer can read capabilities (with both prefixed and relative paths)
            UiResponse caps = ui.handle(new UiRequest(
                "GET", "/varde/api/capabilities", null, null, UiUser.viewer("ada"), false));
            assertThat(caps.status()).isEqualTo(200);
            assertThat(new String(caps.body(), StandardCharsets.UTF_8))
                .contains("\"user\":\"ada\"")
                .contains("\"writable\":false")
                .contains("\"payloads\":false");

            UiResponse health = ui.handle(new UiRequest(
                "GET", "/api/health", null, null, UiUser.viewer("ada"), false));
            assertThat(health.status()).isEqualTo(200);
            assertThat(new String(health.body(), StandardCharsets.UTF_8)).contains("\"status\":\"UP\"");

            // Viewer cannot mutate even with CSRF header
            UiResponse viewerPost = ui.handle(new UiRequest(
                "POST", "/varde/api/topics/none/pause", null, null, UiUser.viewer("ada"), true));
            assertThat(viewerPost.status()).isEqualTo(403);

            // Operator without CSRF header is refused
            UiResponse noCsrf = ui.handle(new UiRequest(
                "POST", "/varde/api/topics/none/pause", null, null, UiUser.operator("ada"), false));
            assertThat(noCsrf.status()).isEqualTo(403);
            assertThat(new String(noCsrf.body(), StandardCharsets.UTF_8)).contains("missing_csrf_header");

            // Operator with CSRF header succeeds
            UiResponse ok = ui.handle(new UiRequest(
                "POST", "/varde/api/topics/none/pause", null, null, UiUser.operator("ada"), true));
            assertThat(ok.status()).isEqualTo(200);
            assertThat(new String(ok.body(), StandardCharsets.UTF_8)).contains("\"paused\":false");

            // Oversized body is rejected with 413
            String huge = "x".repeat(VardeUi.MAX_REQUEST_BODY_BYTES + 1);
            UiResponse tooLarge = ui.handle(new UiRequest(
                "POST", "/varde/api/topics/none/pause", null, huge, UiUser.operator("ada"), true));
            assertThat(tooLarge.status()).isEqualTo(413);
        }
    }
}
