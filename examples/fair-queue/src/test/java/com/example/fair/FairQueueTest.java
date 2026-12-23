package com.example.fair;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.assertj.core.api.Assertions.assertThat;

/** Tasks only run when a test says so, so what is queued at that moment is known. */
@SpringBootTest
@VardeTest(processing = VardeTest.Processing.MANUAL)
class FairQueueTest {

    /** Remembers the most reports of a customer that it has rendered at once. */
    static class CountingRenderer extends ReportRenderer {
        private final Map<String, Integer> running = new ConcurrentHashMap<>();
        private final Map<String, Integer> most = new ConcurrentHashMap<>();

        @Override
        void render(String customer, long report) throws InterruptedException {
            most.merge(customer, running.merge(customer, 1, Integer::sum), Math::max);
            Thread.sleep(5);
            running.merge(customer, -1, Integer::sum);
        }
    }

    @TestConfiguration
    static class Renderers {
        @Bean
        @Primary
        CountingRenderer countingRenderer() {
            return new CountingRenderer();
        }
    }

    @Autowired
    ReportController reports;

    @Autowired
    CountingRenderer renderer;

    @Autowired
    VardeTester varde;

    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    void noReports() {
        jdbc.execute("TRUNCATE report");
    }

    @Test
    void smallCustomersDontWaitForTheBigOne() {
        reports.order("big", 100);
        IntStream.rangeClosed(1, 4).forEach(i -> reports.order("small-" + i, 1));

        varde.step(Reports.class); // one claim of 8 tasks

        assertThat(ready()).containsAllEntriesOf(Map.of("small-1", 1, "small-2", 1, "small-3", 1, "small-4", 1));
        assertThat(ready().get("big")).isBetween(1, 4);
    }

    @Test
    void aCustomerGetsAtMostFourAtOnce() {
        reports.order("big", 40);
        varde.drain(Reports.class);

        assertThat(ready()).containsEntry("big", 40);
        assertThat(renderer.most.get("big")).isBetween(1, 4);
    }

    private Map<String, Integer> ready() {
        return reports.customers().stream()
            .collect(Collectors.toMap(ReportController.Customer::customer, ReportController.Customer::ready));
    }
}
