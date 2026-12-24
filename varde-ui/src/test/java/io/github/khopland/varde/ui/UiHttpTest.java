package io.github.khopland.varde.ui;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The parts of a request that need no server: hosts, query parameters and static files. */
class UiHttpTest {

    private static final int BOUND = 8085;

    @Test
    void loopbackServersAnswerToLoopbackNamesOnTheirPort() {
        UiHosts hosts = new UiHosts("127.0.0.1", List.of());
        assertThat(hosts.allowsHost("127.0.0.1:8085", BOUND)).isTrue();
        assertThat(hosts.allowsHost("LOCALHOST:8085", BOUND)).isTrue();
        assertThat(hosts.allowsHost("localhost.:8085", BOUND)).isTrue();
        assertThat(hosts.allowsHost("[::1]:8085", BOUND)).isTrue();
        assertThat(hosts.allowsHost("[0:0:0:0:0:0:0:1]:8085", BOUND)).isTrue();
        assertThat(hosts.allowsHost("localhost:9000", BOUND)).isFalse();
        assertThat(hosts.allowsHost("localhost", BOUND)).isFalse();
        assertThat(hosts.allowsHost("localhost", 80)).isTrue();
        assertThat(hosts.allowsHost("evil.example:8085", BOUND)).isFalse();
        assertThat(hosts.allowsHost(null, BOUND)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {"2001:db8::1", "[2001:db8::1]", "2001:DB8:0::1"})
    void ipv6AddressesMatchInBracketsHoweverTheyAreWritten(String configured) {
        UiHosts hosts = new UiHosts(configured, List.of());
        assertThat(hosts.allowsHost("[2001:db8::1]:8085", BOUND)).isTrue();
        assertThat(hosts.allowsHost("[2001:db8:0:0:0:0:0:1]:8085", BOUND)).isTrue();
        assertThat(hosts.allowsOrigin("http://[2001:db8::1]:8085", BOUND)).isTrue();
        assertThat(hosts.allowsHost("[2001:db8::2]:8085", BOUND)).isFalse();
        assertThat(hosts.allowsHost("[2001:db8::1]:8086", BOUND)).isFalse();
        // Without brackets there is no telling where the address ends
        assertThat(hosts.allowsHost("2001:db8::1:8085", BOUND)).isFalse();
        assertThat(hosts.allowsHost("[::1]:8085", BOUND)).isFalse();
    }

    @Test
    void allowedHostsMatchAnyPortOrTheOneTheyGive() {
        UiHosts hosts = new UiHosts("0.0.0.0", List.of("Varde.example.com", "10.0.0.5:9443", "tls.example:443", "2001:db8::7"));
        assertThat(hosts.allowsHost("varde.example.com", BOUND)).isTrue();
        assertThat(hosts.allowsHost("varde.example.com:8443", BOUND)).isTrue();
        assertThat(hosts.allowsOrigin("https://varde.example.com", BOUND)).isTrue();
        assertThat(hosts.allowsHost("10.0.0.5:9443", BOUND)).isTrue();
        assertThat(hosts.allowsHost("10.0.0.5:8085", BOUND)).isFalse();
        assertThat(hosts.allowsHost("tls.example", BOUND)).isTrue();
        assertThat(hosts.allowsOrigin("https://tls.example", BOUND)).isTrue();
        assertThat(hosts.allowsOrigin("http://tls.example", BOUND)).isFalse();
        assertThat(hosts.allowsHost("[2001:db8::7]:8085", BOUND)).isTrue();
        // Every interface includes loopback, but is no name of its own
        assertThat(hosts.allowsHost("localhost:8085", BOUND)).isTrue();
        assertThat(hosts.allowsHost("0.0.0.0:8085", BOUND)).isFalse();
        assertThat(hosts.allowsHost("varde.example.com.evil.example", BOUND)).isFalse();
        assertThat(hosts.allowsHost("sub.varde.example.com", BOUND)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "null", "ftp://localhost:8085", "http://evil.example", "http://localhost:8085@evil.example", "http:localhost", "::"
    })
    void refusesOtherOrigins(String origin) {
        assertThat(new UiHosts("localhost", List.of()).allowsOrigin(origin, BOUND)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "", "https://varde.example", "*.example.com", "*", "varde.example/path", "host:0", "host:70000", "host:x", "[::1", "[host]"
    })
    void refusesAllowedHostsThatCouldNeverMatch(String entry) {
        assertThatThrownBy(() -> new UiHosts("127.0.0.1", List.of(entry))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void knowsWildcardAddresses() {
        assertThat(List.of("0.0.0.0", "::", "[::]", "0:0:0:0:0:0:0:0")).allMatch(UiHosts::isWildcard);
        assertThat(List.of("127.0.0.1", "::1", "varde.example")).noneMatch(UiHosts::isWildcard);
    }

    @Test
    void limitsAreCappedAndOffsetsAreNot() {
        assertThat(UiHttp.parseQueryInt("limit=9000", "limit", 50)).isEqualTo(500);
        assertThat(UiHttp.parseQueryInt("limit=0", "limit", 50)).isEqualTo(1);
        assertThat(UiHttp.parseQueryOffset("offset=9000", "offset")).isEqualTo(9000);
        assertThat(UiHttp.parseQueryOffset("offset=0", "offset")).isZero();
        assertThat(UiHttp.parseQueryOffset("offset=-5", "offset")).isZero();
        assertThat(UiHttp.parseQueryOffset(null, "offset")).isZero();
    }

    @Test
    void outcomeScansReachBackAMonthAtMost() {
        Instant anchor = Instant.parse("2026-03-01T00:00:00Z");
        Duration day = Duration.ofDays(1);
        assertThat(TasksUiHandler.outcomesFrom(null, anchor, day)).isEqualTo(anchor.minus(day));
        assertThat(TasksUiHandler.outcomesFrom(anchor.minus(Duration.ofDays(20)), anchor, day))
            .isEqualTo(anchor.minus(Duration.ofDays(20)));
        assertThat(TasksUiHandler.outcomesFrom(Instant.EPOCH, anchor, day)).isEqualTo(anchor.minus(Duration.ofDays(31)));
    }

    @Test
    void servesFilesButNoDirectoryListings() {
        String classes = "/io/github/khopland/varde/ui";
        assertThat(UiHttp.loadResourceOrNull(classes + "/VardeUiServer.class")).isNotEmpty();
        assertThat(VardeUiServer.class.getResource(classes)).isNotNull();
        assertThat(UiHttp.loadResourceOrNull(classes)).isNull();
        assertThat(UiHttp.loadResourceOrNull(classes + "/")).isNull();
        assertThat(UiHttp.loadResourceOrNull("/org/junit/jupiter/api/Test.class")).isNotEmpty();
        assertThat(UiHttp.loadResourceOrNull("/org/junit/jupiter/api")).isNull();
        assertThat(UiHttp.loadResourceOrNull("/nothing/here.js")).isNull();
    }
}
