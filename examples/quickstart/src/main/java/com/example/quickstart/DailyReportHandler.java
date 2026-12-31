package com.example.quickstart;

import java.time.ZoneOffset;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.recurring.RecurringSchedule;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Runs every morning, on one node, however many there are. */
@Component
public class DailyReportHandler implements TopicHandler<Void> {

    private static final Logger log = LoggerFactory.getLogger(DailyReportHandler.class);

    private final JdbcTemplate jdbc;

    public DailyReportHandler(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public TopicRef<Void> topic() {
        return Topics.DAILY_REPORT;
    }

    @Bean
    static RecurringSchedule<Void> everyMorning() {
        return RecurringSchedule.cron("daily-report", Topics.DAILY_REPORT, "all", "0 7 * * *", ZoneOffset.UTC);
    }

    @Override
    public Decision handle(Task<Void> task) {
        log.info("Orders by status: {}", jdbc.queryForList("SELECT status, count(*) FROM orders GROUP BY status ORDER BY status"));
        return Decision.success();
    }
}
