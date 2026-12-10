package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.stereotype.Service;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.annotation.Transactional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(
    classes = VardeSpringBootTest.TestApp.class,
    properties = {
        "varde.heartbeat-interval=250ms",
        "varde.node-lease=2s",
        "varde.manage-partitions=false"
    }
)
@DirtiesContext
class VardeSpringBootTest {

    record TaxFiling(String fnr, int year) {}
    record CustomPayload(String value) {}

    static final TopicRef<TaxFiling> FILINGS = TopicRef.of("tax-filings", TaxFiling.class);
    static final TopicRef<CustomPayload> CUSTOM = TopicRef.of("custom-codec", CustomPayload.class);

    static final List<TaxFiling> PROCESSED = new CopyOnWriteArrayList<>();
    static final List<CustomPayload> PROCESSED_CUSTOM = new CopyOnWriteArrayList<>();

    @Autowired
    Varde varde;

    @Autowired
    FilingService filingService;

    @Test
    void transactionalPushRollsBackOnExceptionAndCommitsOnSuccess() throws Exception {
        assertThat(varde.isHealthy()).isTrue();

        assertThatThrownBy(() -> filingService.submitAndFail("12345678901", 2026))
            .isInstanceOf(IllegalStateException.class);

        // Rolled back: nothing was enqueued or processed
        Thread.sleep(100);
        assertThat(PROCESSED).isEmpty();

        // Committed: enqueued in same tx and woken after commit
        filingService.submit("12345678901", 2026);
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && PROCESSED.isEmpty()) {
            Thread.sleep(20);
        }
        assertThat(PROCESSED).containsExactly(new TaxFiling("12345678901", 2026));
    }

    @Test
    void multiplePayloadCodecsBeansAllRegisterWithoutDroppingJackson() throws Exception {
        varde.push(TaskDraft.of(CUSTOM, "c-1", new CustomPayload("hello")));
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && PROCESSED_CUSTOM.isEmpty()) {
            Thread.sleep(20);
        }
        assertThat(PROCESSED_CUSTOM).containsExactly(new CustomPayload("hello"));
    }

    @SpringBootApplication
    @Import(FilingService.class)
    static class TestApp {
        @Bean(destroyMethod = "close")
        EmbeddedVardePostgres.TestDatabase testDatabase() {
            return EmbeddedVardePostgres.createDatabase();
        }

        @Bean
        DataSource dataSource(EmbeddedVardePostgres.TestDatabase testDatabase) {
            return testDatabase.dataSource();
        }

        @Bean
        PayloadCodecs customCodec() {
            return type -> type.type() == CustomPayload.class ? new PayloadCodec<CustomPayload>() {
                @Override
                public String contentType() {
                    return "custom";
                }

                @Override
                public byte[] encode(CustomPayload payload) {
                    return payload.value().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                }

                @Override
                public CustomPayload decode(byte[] bytes) {
                    return new CustomPayload(new String(bytes, java.nio.charset.StandardCharsets.UTF_8));
                }
            } : null;
        }

        @Bean
        VardeConfigurer topics() {
            return builder -> builder
                .topic(FILINGS, TopicOptions.builder().pollInterval(Duration.ofMillis(30)).build(), task -> {
                    PROCESSED.add(task.payload());
                    return Decision.success();
                })
                .topic(CUSTOM, TopicOptions.builder().pollInterval(Duration.ofMillis(30)).build(), task -> {
                    PROCESSED_CUSTOM.add(task.payload());
                    return Decision.success();
                });
        }
    }

    @Service
    static class FilingService {
        private final Varde varde;

        FilingService(Varde varde) {
            this.varde = varde;
        }

        @Transactional
        public void submit(String fnr, int year) {
            varde.push(TaskDraft.of(FILINGS, fnr, new TaxFiling(fnr, year)));
        }

        @Transactional
        public void submitAndFail(String fnr, int year) {
            varde.push(TaskDraft.of(FILINGS, fnr, new TaxFiling(fnr, year)));
            throw new IllegalStateException("rollback!");
        }
    }
}
