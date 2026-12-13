package io.github.khopland.varde.flow;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.crypto.KeyWrapper;
import io.github.khopland.varde.crypto.PostgresKeyStore;
import io.github.khopland.varde.crypto.VardeCrypto;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.junit.VardeTester;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class CheckpointsCryptoAndSchemaTest {

    record Customer(String nationalId, String name) {}

    record Statement(String nationalId, String body) {}

    private static final TopicRef<Customer> CUSTOMERS = TopicRef.of("customers", Customer.class);
    private static final TopicRef<String> PLAIN = TopicRef.of("plain", String.class);
    private static final byte[] KEK = "kek-1-0123456789abcdef0123456789".getBytes(StandardCharsets.UTF_8);
    private static final byte[] HASH_KEY = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8);
    private static final TopicOptions OPTIONS = TopicOptions.builder()
        .concurrency(1)
        .batchSize(1)
        .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1)).attempts(10))
        .build();

    private final JacksonPayloadCodecs json = new JacksonPayloadCodecs(JsonMapper.builder().build());
    private final AtomicReference<VardeCrypto> crypto = new AtomicReference<>();

    private final VardeFlows flows = VardeFlows.builder()
        .checkpointCodecs((task, engineCodecs) -> crypto.get().sealingCodecs(
            VardeCrypto.decrypted(task).subjectId(), "flow_checkpoint:" + task.id()))
        .build();

    private final AtomicInteger statements = new AtomicInteger();
    private final AtomicInteger attempts = new AtomicInteger();
    private final List<Statement> seen = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .codecs(json)
            .configure(flows)
            .topic(VardeCrypto.wireTopic(CUSTOMERS), OPTIONS, task -> crypto.get()
                .decryptingTaskHandler(CUSTOMERS, flows.<Customer>checkpointed((t, cp) -> {
                    Customer customer = t.payload();
                    seen.add(cp.step("statement", () -> {
                        statements.incrementAndGet();
                        return new Statement(customer.nationalId(), "Dear " + customer.name());
                    }));
                    if (attempts.incrementAndGet() == 1) {
                        throw new IllegalStateException("printer jam");
                    }
                    return Decision.success();
                }))
                .handle(task)));

    @Test
    void checkpointsOfEncryptedTasksAreSealedUnderTheSubjectKeyAndReplay() throws Exception {
        PostgresKeyStore keyStore = new PostgresKeyStore(ext.dataSource(), KeyWrapper.aesGcm("kek-1", Map.of("kek-1", KEK)), HASH_KEY);
        PostgresKeyStore.migrate(ext.dataSource());
        crypto.set(new VardeCrypto(keyStore, json));

        TaskDraft<byte[]> draft = crypto.get().encryptDraft(
            CUSTOMERS, "subject-1", "cust-1", new Customer("010190-12345", "Kari Nordmann"), Map.of());
        long taskId = ext.varde().push(draft).taskId();

        TopicRef<byte[]> wire = VardeCrypto.wireTopic(CUSTOMERS);
        ext.tester().step(wire);

        byte[] stored;
        String contentType;
        try (Connection conn = ext.dataSource().getConnection();
             java.sql.Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                 "SELECT content_type, payload FROM varde.flow_checkpoint WHERE task_id = " + taskId)) {
            assertThat(rs.next()).isTrue();
            contentType = rs.getString(1);
            stored = rs.getBytes(2);
        }
        assertThat(contentType).isEqualTo("sealed+json");
        String raw = new String(stored, StandardCharsets.ISO_8859_1);
        assertThat(raw).doesNotContain("010190-12345").doesNotContain("Kari");

        ext.advanceClock(Duration.ofSeconds(10));
        ext.tester().step(wire);

        assertThat(statements).hasValue(1);
        assertThat(seen).containsExactly(
            new Statement("010190-12345", "Dear Kari Nordmann"),
            new Statement("010190-12345", "Dear Kari Nordmann"));
        assertThat(ext.tester().findTask(wire, draft.identifier()).orElseThrow().state()).isEqualTo("succeeded");
        try (Connection conn = ext.dataSource().getConnection();
             java.sql.Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM varde.flow_checkpoint")) {
            rs.next();
            assertThat(rs.getInt(1)).isZero();
        }
    }

    @Test
    void customSchemaHoldsTheFlowTablesAndCheckpoints() throws Exception {
        VardeFlows schemaFlows = VardeFlows.builder().build();
        AtomicInteger runs = new AtomicInteger();
        AtomicInteger tries = new AtomicInteger();
        List<String> results = new ArrayList<>();
        try (Varde varde = Varde.builder(ext.dataSource())
            .schema("flow_custom_it")
            .heartbeatInterval(Duration.ofMillis(200))
            .nodeLease(Duration.ofSeconds(2))
            .configure(schemaFlows)
            .topic(PLAIN, TopicOptions.builder()
                .concurrency(1)
                .batchSize(1)
                .pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(10), Duration.ofMillis(10)).attempts(5))
                .build(), schemaFlows.checkpointed((task, cp) -> {
                    String value = cp.step("compute", () -> task.payload() + "-" + runs.incrementAndGet());
                    synchronized (results) {
                        results.add(value);
                    }
                    if (tries.incrementAndGet() == 1) {
                        assertThat(countIn("flow_custom_it")).isEqualTo(1);
                        throw new IllegalStateException("first try fails");
                    }
                    return Decision.success();
                }))
            .build()) {
            varde.start();
            varde.push(TaskDraft.of(PLAIN, "p-1", "hello"));
            VardeTester.of(varde).drain(PLAIN, Duration.ofSeconds(20));

            assertThat(runs).hasValue(1);
            synchronized (results) {
                assertThat(results).containsExactly("hello-1", "hello-1");
            }
            assertThat(countIn("flow_custom_it")).isZero();
            for (String table : List.of("flow_run", "flow_event", "flow_signal", "flow_state", "flow_checkpoint")) {
                assertThat(tableExists("flow_custom_it", table)).as(table).isTrue();
            }
        }
    }

    private int countIn(String schema) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             java.sql.Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM " + schema + ".flow_checkpoint")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private boolean tableExists(String schema, String table) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             java.sql.Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT to_regclass('" + schema + "." + table + "') IS NOT NULL")) {
            rs.next();
            return rs.getBoolean(1);
        }
    }
}
