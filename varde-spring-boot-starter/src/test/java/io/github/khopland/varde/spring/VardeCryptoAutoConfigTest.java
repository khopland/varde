package io.github.khopland.varde.spring;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.crypto.EncryptedTopicHandler;
import io.github.khopland.varde.crypto.EncryptedTopicSpec;
import io.github.khopland.varde.crypto.KeyProvider;
import io.github.khopland.varde.crypto.KeyWrapper;
import io.github.khopland.varde.crypto.PostgresKeyStore;
import io.github.khopland.varde.crypto.VardeCrypto;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.TestTask;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.DelegatingDataSource;

import static org.assertj.core.api.Assertions.assertThat;

class VardeCryptoAutoConfigTest {

    @VardeName("crypto-notes")
    interface NotesTopic extends EncryptedTopicSpec<String> {}

    @VardeName("crypto-bin")
    interface BinTopic extends EncryptedTopicSpec<byte[]> {}

    @VardeName("crypto-void")
    interface VoidTopic extends EncryptedTopicSpec<Void> {}

    @VardeName("crypto-json")
    interface JsonTopic extends EncryptedTopicSpec<SampleRecord> {}

    @VardeName("crypto-auto-notes")
    static final class AutoNotesHandler implements EncryptedTopicHandler<String> {
        private final List<VardeCrypto.DecryptedTask<String>> seen = new CopyOnWriteArrayList<>();
        private final CountDownLatch latch = new CountDownLatch(1);

        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(20));
        }

        @Override
        public Decision handle(VardeCrypto.DecryptedTask<String> task) {
            seen.add(task);
            latch.countDown();
            return Decision.success();
        }
    }

    static final String KEK_A = key(32, 1);
    static final String KEK_B = key(32, 2);
    static final String SUBJECT_HASH_KEY = key(32, 3);

    static EmbeddedVardePostgres.@Nullable TestDatabase db;

    @BeforeAll
    static void startDatabase() {
        db = EmbeddedVardePostgres.createDatabase();
    }

    @AfterAll
    static void stopDatabase() {
        if (db != null) {
            db.close();
        }
    }

    private static DataSource dataSource() {
        return Objects.requireNonNull(db, "database").dataSource();
    }

    private ApplicationContextRunner runner(DataSource dataSource) {
        return new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeCryptoAutoConfiguration.class))
            // Wrapped so closing the context leaves the shared pool open
            .withBean(DataSource.class, () -> new DelegatingDataSource(dataSource));
    }

    record SampleRecord(String label, int count) {}

    @Test
    void supportsBuiltInAndJacksonCodecsTogetherWithVardeAutoConfiguration() {
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeCryptoAutoConfiguration.class))
            .withBean(DataSource.class, () -> new DelegatingDataSource(dataSource()))
            .withPropertyValues(
                "varde.auto-start=false",
                "varde.crypto.keks.kek-a=" + KEK_A,
                "varde.crypto.subject-hash-key=" + SUBJECT_HASH_KEY)
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(Varde.class);
                VardeCrypto crypto = ctx.getBean(VardeCrypto.class);

                // Built-in codecs (String, byte[], Void) work even though JacksonPayloadCodecs defers byte[] and Void
                TaskDraft<byte[]> strDraft = crypto.encryptDraft(NotesTopic.class, "subj-all", "raw-s", "plain-text", Map.of());
                TaskDraft<byte[]> binDraft = crypto.encryptDraft(BinTopic.class, "subj-all", "raw-b", new byte[] {9, 8, 7}, Map.of());
                TaskDraft<byte[]> voidDraft = crypto.encryptDraft(VoidTopic.class, "subj-all", "raw-v", null, Map.of());
                TaskDraft<byte[]> jsonDraft = crypto.encryptDraft(JsonTopic.class, "subj-all", "raw-j", new SampleRecord("ok", 42), Map.of());

                List<Object> decoded = new ArrayList<>();
                assertThat(crypto.decryptingHandler(NotesTopic.class, t -> {
                    decoded.add(t.payload());
                    return Decision.success();
                }).handle(wireTask(strDraft))).isEqualTo(Decision.success());
                assertThat(crypto.decryptingHandler(BinTopic.class, t -> {
                    decoded.add(t.payload());
                    return Decision.success();
                }).handle(wireTask(binDraft)))
                    .isEqualTo(Decision.success());
                assertThat(crypto.decryptingHandler(VoidTopic.class, t -> {
                    decoded.add(t.payload());
                    return Decision.success();
                }).handle(wireTask(voidDraft)))
                    .isEqualTo(Decision.success());
                assertThat(crypto.decryptingHandler(JsonTopic.class, t -> {
                    decoded.add(t.payload());
                    return Decision.success();
                }).handle(wireTask(jsonDraft)))
                    .isEqualTo(Decision.success());

                assertThat(decoded.get(0)).isEqualTo("plain-text");
                assertThat((byte[]) decoded.get(1)).containsExactly(9, 8, 7);
                assertThat(decoded.get(2)).isNull();
                assertThat(decoded.get(3)).isEqualTo(new SampleRecord("ok", 42));
            });
    }

    @Test
    void wiresKeyStoreAndCryptoFromPropertiesAndCreatesTheKeyTable() {
        runner(dataSource())
            .withPropertyValues(
                "varde.crypto.keks.kek-a=" + KEK_A,
                "varde.crypto.keks.kek-b=" + KEK_B,
                "varde.crypto.active-kek-id=kek-b",
                "varde.crypto.subject-hash-key=" + SUBJECT_HASH_KEY,
                "varde.crypto.on-shredded=dead-letter")
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(KeyWrapper.class);
                assertThat(ctx).hasSingleBean(PostgresKeyStore.class);
                assertThat(ctx.getBean(KeyWrapper.class).activeKekId()).isEqualTo("kek-b");
                assertThat(tableExists(dataSource(), "varde.crypto_key")).isTrue();

                VardeCrypto crypto = ctx.getBean(VardeCrypto.class);
                KeyProvider keys = ctx.getBean(KeyProvider.class);
                TaskDraft<byte[]> draft = crypto.encryptDraft(NotesTopic.class, "subj-1", "raw-1", "hello", Map.of("email", "a@b.c"));
                List<VardeCrypto.DecryptedTask<String>> seen = new ArrayList<>();
                var handler = crypto.decryptingHandler(NotesTopic.class, task -> {
                    seen.add(task);
                    return Decision.success();
                });

                assertThat(handler.handle(wireTask(draft))).isEqualTo(Decision.success());
                assertThat(seen).singleElement().satisfies(task -> {
                    assertThat(task.payload()).isEqualTo("hello");
                    assertThat(task.rawIdentifier()).isEqualTo("raw-1");
                    assertThat(task.sensitiveHeaders()).containsEntry("email", "a@b.c");
                });

                // varde.crypto.on-shredded=dead-letter reaches the handler.
                keys.shred("subj-1");
                assertThat(handler.handle(wireTask(draft))).isInstanceOf(Decision.DeadLetter.class);
            });
    }

    @Test
    void createsNothingWithoutKeks() {
        runner(dataSource())
            .withPropertyValues("varde.crypto.subject-hash-key=" + SUBJECT_HASH_KEY)
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).doesNotHaveBean(KeyWrapper.class);
                assertThat(ctx).doesNotHaveBean(KeyProvider.class);
                assertThat(ctx).doesNotHaveBean(VardeCrypto.class);
            });
    }

    @Test
    void createsNothingWhenDisabled() {
        runner(dataSource())
            .withPropertyValues(
                "varde.crypto.enabled=false",
                "varde.crypto.keks.kek-a=" + KEK_A,
                "varde.crypto.subject-hash-key=" + SUBJECT_HASH_KEY)
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).doesNotHaveBean(KeyWrapper.class);
                assertThat(ctx).doesNotHaveBean(VardeCrypto.class);
            });
    }

    @Test
    void failsFastOnIncompleteOrInvalidKeys() {
        runner(dataSource())
            .withPropertyValues(
                "varde.crypto.keks.kek-a=" + KEK_A,
                "varde.crypto.keks.kek-b=" + KEK_B,
                "varde.crypto.subject-hash-key=" + SUBJECT_HASH_KEY)
            .run(ctx -> assertThat(ctx).getFailure().rootCause()
                .hasMessageContaining("varde.crypto.active-kek-id is required"));

        runner(dataSource())
            .withPropertyValues("varde.crypto.keks.kek-a=" + KEK_A)
            .run(ctx -> assertThat(ctx).getFailure().rootCause()
                .hasMessageContaining("varde.crypto.subject-hash-key is required"));

        runner(dataSource())
            .withPropertyValues(
                "varde.crypto.keks.kek-a=" + key(16, 4),
                "varde.crypto.subject-hash-key=" + SUBJECT_HASH_KEY)
            .run(ctx -> assertThat(ctx).getFailure().rootCause()
                .hasMessageContaining("varde.crypto.keks.kek-a must be 32 bytes"));

        String notBase64 = "not base64 at all!";
        runner(dataSource())
            .withPropertyValues(
                "varde.crypto.keks.kek-a=" + KEK_A,
                "varde.crypto.subject-hash-key=" + notBase64)
            .run(ctx -> assertThat(ctx).getFailure().rootCause()
                .hasMessage("varde.crypto.subject-hash-key is not valid base64"));
    }

    @Test
    void buildsTheKeyStoreFromAnApplicationKeyWrapperAndBacksOffForAnApplicationCrypto() {
        KeyWrapper kms = KeyWrapper.aesGcm("kms-1", Map.of("kms-1", Base64.getDecoder().decode(KEK_A)));
        runner(dataSource())
            .withBean(KeyWrapper.class, () -> kms)
            .withPropertyValues("varde.crypto.subject-hash-key=" + SUBJECT_HASH_KEY)
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx.getBean(KeyWrapper.class)).isSameAs(kms);
                assertThat(ctx).hasSingleBean(PostgresKeyStore.class);
                assertThat(ctx).hasSingleBean(VardeCrypto.class);
            });

        runner(dataSource())
            .withPropertyValues(
                "varde.crypto.keks.kek-a=" + KEK_A,
                "varde.crypto.subject-hash-key=" + SUBJECT_HASH_KEY)
            .withBean("applicationCrypto", VardeCrypto.class,
                () -> new VardeCrypto(new PostgresKeyStore(dataSource(), kms, Base64.getDecoder().decode(SUBJECT_HASH_KEY)),
                    PayloadCodecs.builtIn()))
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(VardeCrypto.class);
                assertThat(ctx).hasBean("applicationCrypto");
            });
    }

    @Test
    void leavesTheSchemaAloneWhenMigrationIsOff() {
        try (EmbeddedVardePostgres.TestDatabase fresh = EmbeddedVardePostgres.createDatabase()) {
            runner(fresh.dataSource())
                .withPropertyValues(
                    "varde.migrate-schema=false",
                    "varde.crypto.keks.kek-a=" + KEK_A,
                    "varde.crypto.subject-hash-key=" + SUBJECT_HASH_KEY)
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).hasSingleBean(VardeCrypto.class);
                    assertThat(tableExists(fresh.dataSource(), "varde.crypto_key")).isFalse();
                });
        }
    }

    @Test
    void autoRegistersEncryptedTopicHandlerBeansWhenCryptoIsConfigured() {
        AutoNotesHandler handler = new AutoNotesHandler();
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(VardeAutoConfiguration.class, VardeCryptoAutoConfiguration.class))
            .withBean(DataSource.class, () -> new DelegatingDataSource(dataSource()))
            .withBean(AutoNotesHandler.class, () -> handler)
            .withPropertyValues(
                "varde.heartbeat-interval=200ms",
                "varde.node-lease=2s",
                "varde.defaults.concurrency=3",
                "varde.crypto.keks.kek-a=" + KEK_A,
                "varde.crypto.subject-hash-key=" + SUBJECT_HASH_KEY)
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                Varde varde = ctx.getBean(Varde.class);
                VardeCrypto crypto = ctx.getBean(VardeCrypto.class);
                // Encrypted handlers inherit varde.defaults.* like any other handler
                assertThat(((VardeEngine) varde).registeredTopicOptions(SpecResolver.topicName(AutoNotesHandler.class)))
                    .extracting(TopicOptions::concurrency).isEqualTo(3);

                crypto.push(varde, AutoNotesHandler.class, "subj-auto", "raw-auto-1", "secret-msg", Map.of("ssn", "123"));
                assertThat(handler.latch.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(handler.seen).singleElement().satisfies(task -> {
                    assertThat(task.subjectId()).isEqualTo("subj-auto");
                    assertThat(task.rawIdentifier()).isEqualTo("raw-auto-1");
                    assertThat(task.payload()).isEqualTo("secret-msg");
                    assertThat(task.sensitiveHeaders()).containsEntry("ssn", "123");
                });
            });
    }

    private static TestTask<byte[]> wireTask(TaskDraft<byte[]> draft) {
        return TestTask.of(draft.identifier(), draft.payload()).withTopic(draft.topicName());
    }

    private static boolean tableExists(DataSource dataSource, String table) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT to_regclass('" + table + "') IS NOT NULL")) {
            rs.next();
            return rs.getBoolean(1);
        }
    }

    private static String key(int bytes, int fill) {
        byte[] raw = new byte[bytes];
        for (int i = 0; i < bytes; i++) {
            raw[i] = (byte) (fill * 31 + i);
        }
        return Base64.getEncoder().encodeToString(raw);
    }
}
