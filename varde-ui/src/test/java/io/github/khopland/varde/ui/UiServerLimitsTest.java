package io.github.khopland.varde.ui;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Where the server may be reached, and what one request may cost. */
class UiServerLimitsTest {

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing();

    private VardeUiServer.Builder server() {
        return VardeUiServer.builder(ext.varde(), ext.dataSource()).port(0).authorizer(_ -> true);
    }

    @Test
    void bindsToEveryInterfaceWithTheHostsItIsOpenedAt() throws Exception {
        try (VardeUiServer unnamed = server().host("0.0.0.0").build()) {
            assertThatThrownBy(unnamed::start).isInstanceOf(IllegalStateException.class).hasMessageContaining("allowedHosts");
        }
        try (VardeUiServer ui = server().host("0.0.0.0").allowedHosts("varde.example.com", "[2001:db8::1]:8085").build()) {
            ui.start();
            try (UiClient client = new UiClient(ui)) {
                assertThat(client.rawStatus("GET", "/api/health", "Host: varde.example.com")).isEqualTo(200);
                assertThat(client.rawStatus("GET", "/api/health", "Host: varde.example.com",
                    "Origin: https://varde.example.com")).isEqualTo(200);
                assertThat(client.rawStatus("GET", "/api/health", "Host: [2001:db8::1]:8085")).isEqualTo(200);
                assertThat(client.get("/api/health").statusCode()).isEqualTo(200);
                assertThat(client.rawStatus("GET", "/api/health", "Host: evil.example:" + ui.port())).isEqualTo(403);
                assertThat(client.rawStatus("GET", "/api/health", "Host: varde.example.com",
                    "Origin: https://evil.example")).isEqualTo(403);
            }
        }
        assertThatThrownBy(() -> server().allowedHosts("https://varde.example.com"))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusesLargeAndUnboundedBodies() throws Exception {
        try (VardeUiServer ui = server().build()) {
            ui.start();
            String host = "Host: localhost:" + ui.port();
            try (UiClient client = new UiClient(ui)) {
                assertThat(client.rawStatus("POST", "/api/topics/a/pause", host, "X-Varde-Csrf: 1",
                    "Content-Length: 1000000")).isEqualTo(413);
                assertThat(client.rawStatus("POST", "/api/topics/a/pause", host, "X-Varde-Csrf: 1",
                    "Transfer-Encoding: chunked")).isEqualTo(411);
                assertThat(client.post("/api/topics/a/pause").statusCode()).isEqualTo(200);
            }
        }
    }

    @Test
    void givesUpOnARequestThatTakesTooLongAndServesTheNext() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        AtomicInteger authorized = new AtomicInteger();
        try (VardeUiServer ui = server().maxConcurrentRequests(1).requestTimeout(Duration.ofMillis(300))
                .authorizer(_ -> {
                    if (authorized.getAndIncrement() > 0) {
                        return true;
                    }
                    try {
                        never.await();
                        return true;
                    } catch (InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                }).build()) {
            ui.start();
            try (UiClient client = new UiClient(ui);
                 Connection conn = ext.dataSource().getConnection();
                 Statement st = conn.createStatement()) {
                HttpResponse<String> stuck = client.get("/api/health");
                assertThat(stuck.statusCode()).isEqualTo(503);
                assertThat(stuck.body()).contains("timeout");

                conn.setAutoCommit(false);
                st.execute("LOCK TABLE " + ext.varde().schema() + ".dead_letter IN ACCESS EXCLUSIVE MODE");
                HttpResponse<String> blocked = client.get("/api/topics/any/dead-letters");
                assertThat(blocked.statusCode()).isEqualTo(503);
                assertThat(blocked.body()).contains("timeout");
                conn.rollback();

                assertThat(client.get("/api/topics/any/dead-letters").statusCode()).isEqualTo(200);
            }
        }
    }

    @Test
    void remembersWhichModulesAreInstalled() throws Exception {
        AtomicInteger checkouts = new AtomicInteger();
        DataSource counting = (DataSource) Proxy.newProxyInstance(
            getClass().getClassLoader(), new Class<?>[] {DataSource.class}, (_, method, args) -> {
                if (method.getName().equals("getConnection")) {
                    checkouts.incrementAndGet();
                }
                try {
                    return method.invoke(ext.dataSource(), args);
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            });
        try (VardeUiServer ui = VardeUiServer.builder(ext.varde(), counting).port(0).build()) {
            ui.start();
            try (UiClient client = new UiClient(ui)) {
                for (String path : new String[] {"/api/capabilities", "/api/capabilities", "/api/flows", "/api/feeds"}) {
                    assertThat(client.get(path).statusCode()).isEqualTo(200);
                }
            }
        }
        assertThat(checkouts).hasValue(1);
    }

    @Test
    void badTimesAreTheCallersMistake() throws Exception {
        try (VardeUiServer ui = server().build()) {
            ui.start();
            try (UiClient client = new UiClient(ui)) {
                assertThat(client.post("/api/outcomes/1/replay?completedAt=yesterday").statusCode()).isEqualTo(400);
                assertThat(client.post("/api/outcomes/1/replay").statusCode()).isEqualTo(400);
                assertThat(client.post("/api/outcomes/1/replay?completedAt=2026-01-01T00:00:00Z").statusCode()).isEqualTo(404);
                assertThat(client.get("/api/topics/a/outcomes?from=0001-01-01T00:00:00Z").statusCode()).isEqualTo(200);
            }
        }
    }

    @Test
    void startsAndClosesAgainFromAnyThread() throws Exception {
        VardeUiServer ui = server().build();
        for (int round = 0; round < 3; round++) {
            Thread[] starters = new Thread[4];
            for (int i = 0; i < starters.length; i++) {
                starters[i] = Thread.ofVirtual().start(ui::start);
            }
            for (Thread starter : starters) {
                starter.join();
            }
            try (UiClient client = new UiClient(ui)) {
                assertThat(client.get("/api/health").statusCode()).isEqualTo(200);
            }
            ui.close();
            ui.close();
            assertThatThrownBy(ui::port).isInstanceOf(IllegalStateException.class);
        }
    }
}
