package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.actuate.info.Info;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.env.MockEnvironment;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for DevTools fast-lifecycle defaults, UI URL formatting, enriched Actuator endpoint, InfoContributor, and interrupted lease release. */
@SpringBootTest(
    classes = VardeDevToolsAndActuatorPolishTest.App.class,
    properties = "varde.node-name=polish-node"
)
@VardeTest(processing = VardeTest.Processing.MANUAL)
class VardeDevToolsAndActuatorPolishTest {

    static final TopicRef<String> DEMO = TopicRef.of("polish-demo", String.class);

    static class DemoHandler {
        @VardeTask(name = "polish-demo")
        public void handle(String payload) {}
    }

    @Autowired Varde varde;
    @Autowired VardeTester tester;
    @Autowired VardeActuatorEndpoint actuator;
    @Autowired VardeInfoContributor infoContributor;
    @Autowired JdbcTemplate jdbc;

    @Test
    void actuatorOverviewIncludesSchemaModeAndTotalsAndTopicReturnsInfoOrNullForUnknown() {
        varde.push(DEMO, "k-1", "hello");

        Map<String, Object> overview = actuator.overview();
        assertThat(overview).containsEntry("schema", varde.schema());
        assertThat(overview).containsEntry("mode", "worker");
        assertThat(overview.get("totals")).isInstanceOf(VardeActuatorEndpoint.QueueTotals.class);
        VardeActuatorEndpoint.QueueTotals totals = (VardeActuatorEndpoint.QueueTotals) overview.get("totals");
        assertThat(totals.ready()).isGreaterThanOrEqualTo(1);

        Map<String, Object> topic = actuator.topic(DEMO.name());
        assertThat(topic).isNotNull();
        assertThat(topic).containsKeys("topic", "info", "stats", "deadLetters", "activeTasks");

        assertThat(actuator.topic("non-existent-topic")).isNull();
    }

    @Test
    void infoContributorReportsZeroQueryMetadata() {
        Info.Builder builder = new Info.Builder();
        infoContributor.contribute(builder);
        Info info = builder.build();

        @SuppressWarnings("unchecked")
        Map<String, Object> details = (Map<String, Object>) info.get("varde");
        assertThat(details).isNotNull();
        assertThat(details).containsEntry("schema", varde.schema());
        assertThat(details).containsEntry("mode", "worker");
        assertThat(details).containsEntry("nodeName", "polish-node");
        assertThat(details).containsKey("version");
        assertThat(details).containsKey("running");
        assertThat(details).containsKey("healthy");
        @SuppressWarnings("unchecked")
        List<String> topics = (List<String>) details.get("topics");
        assertThat(topics).contains(DEMO.name());
        assertThat(details.get("modules")).isInstanceOf(Map.class);
    }

    @Test
    void uiUrlFormattingNormalizesWildcardsAndPaths() {
        assertThat(VardeUiAutoConfiguration.formatEmbeddedUrl(false, null, 8080, null, "/varde"))
            .isEqualTo("http://localhost:8080/varde");
        assertThat(VardeUiAutoConfiguration.formatEmbeddedUrl(true, "0.0.0.0", 8443, "/app/", "/varde/"))
            .isEqualTo("https://localhost:8443/app/varde");
        assertThat(VardeUiAutoConfiguration.formatEmbeddedUrl(false, "::", 9000, "/", ""))
            .isEqualTo("http://localhost:9000/");
        assertThat(VardeUiAutoConfiguration.normalizeHost("127.0.0.1")).isEqualTo("127.0.0.1");
    }

    @Test
    void devToolsFastLifecycleDefaultsApplyOnlyToUnsetProperties() {
        VardeProperties props = new VardeProperties();
        MockEnvironment empty = new MockEnvironment();

        var fast = VardeAutoConfiguration.resolveTimings(props, empty, true, false);
        assertThat(fast.devToolsApplied()).isTrue();
        assertThat(fast.shutdownDrainTimeout()).isEqualTo(Duration.ofSeconds(2));
        assertThat(fast.heartbeatInterval()).isEqualTo(Duration.ofSeconds(2));
        assertThat(fast.nodeLease()).isEqualTo(Duration.ofSeconds(6));

        var disabled = VardeAutoConfiguration.resolveTimings(props, empty, false, false);
        assertThat(disabled.devToolsApplied()).isFalse();
        assertThat(disabled.shutdownDrainTimeout()).isEqualTo(Duration.ofSeconds(30));

        props.setShutdownDrainTimeout(Duration.ofSeconds(15));
        MockEnvironment custom = new MockEnvironment().withProperty("varde.shutdown-drain-timeout", "15s");
        var partial = VardeAutoConfiguration.resolveTimings(props, custom, true, false);
        assertThat(partial.shutdownDrainTimeout()).isEqualTo(Duration.ofSeconds(15));
        assertThat(partial.nodeLease()).isEqualTo(Duration.ofSeconds(6));
    }

    @Test
    void aDebuggedApplicationLeavesTheLeaseToTheEngineUnlessItIsSet() {
        MockEnvironment empty = new MockEnvironment();
        var debugged = VardeAutoConfiguration.resolveTimings(new VardeProperties(), empty, true, true);
        assertThat(debugged.nodeLease()).isNull();
        assertThat(debugged.shutdownDrainTimeout()).isEqualTo(Duration.ofSeconds(2));
        assertThat(VardeAutoConfiguration.resolveTimings(new VardeProperties(), empty, false, true).nodeLease()).isNull();

        VardeProperties props = new VardeProperties();
        props.setNodeLease(Duration.ofSeconds(20));
        assertThat(VardeAutoConfiguration.resolveTimings(props, empty, true, true).nodeLease()).isEqualTo(Duration.ofSeconds(20));
        MockEnvironment asTheDefault = new MockEnvironment().withProperty("varde.node-lease", "30s");
        assertThat(VardeAutoConfiguration.resolveTimings(new VardeProperties(), asTheDefault, false, true).nodeLease())
            .isEqualTo(Duration.ofSeconds(30));
    }

    @Test
    void interruptedCloseStillReleasesNodeLeaseImmediately() {
        Varde extra = Varde.builder(jdbc.getDataSource())
            .schema(varde.schema())
            .nodeName("interrupted-devtools-node")
            .migrateSchema(false)
            .build();
        extra.start();
        long nodeId = ((VardeEngine) extra).nodeId();
        assertThat(nodeId).isPositive();

        Thread.currentThread().interrupt();
        try {
            extra.close();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted(); // clear interrupt flag before assertions
        }

        Boolean stopped = jdbc.queryForObject(
            "SELECT stopped_at IS NOT NULL FROM " + varde.schema() + ".node WHERE id = ?",
            Boolean.class,
            nodeId
        );
        assertThat(stopped).isTrue();
    }

    @SpringBootApplication
    static class App {
        @Bean
        DemoHandler demoHandler() {
            return new DemoHandler();
        }
    }
}
