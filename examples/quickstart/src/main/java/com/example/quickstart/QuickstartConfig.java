package com.example.quickstart;

import java.time.Duration;

import io.github.khopland.varde.recurring.RecurringSchedule;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Declares recurring schedules. Topic handlers ({@link OrderFulfillmentHandler},
 * {@link OrderNotificationHandler}, {@link OrderDigestHandler}) are plain {@code @Component}
 * classes implementing {@code TopicHandler} / {@code KeyTopicHandler} and are auto-discovered by
 * {@code varde-spring-boot-starter}.
 */
@Configuration
public class QuickstartConfig {

    @Bean
    RecurringSchedule<String> digestSchedule() {
        return RecurringSchedule.fixedRate(
            "order-digest",
            OrderDigestHandler.class,
            "digest-singleton",
            "send-digest",
            Duration.ofMinutes(5)
        );
    }
}
