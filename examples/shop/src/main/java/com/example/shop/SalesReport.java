package com.example.shop;

import java.time.Duration;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.recurring.RecurringSchedule;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Runs once a minute, on one node, however many there are. */
@Component
public class SalesReport implements KeyTopicHandler {

    private static final Logger log = LoggerFactory.getLogger(SalesReport.class);

    private final JdbcTemplate jdbc;

    public SalesReport(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Bean
    static RecurringSchedule<Void> everyMinute() {
        return RecurringSchedule.fixedRate("sales-report", SalesReport.class, "all", Duration.ofMinutes(1));
    }

    @Override
    public Decision handle(String identifier) {
        log.info("Orders by status: {}", jdbc.queryForList("SELECT status, count(*) FROM orders GROUP BY status ORDER BY status"));
        return Decision.success();
    }
}
