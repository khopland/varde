package com.example.quickstart;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.spring.VardeConfigurer;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class QuickstartConfig {

    private final List<String> digestsSent = new CopyOnWriteArrayList<>();

    public List<String> digestsSent() {
        return digestsSent;
    }

    @Bean
    VardeConfigurer vardeTopics(OrderHandlers orderHandlers) {
        return builder -> builder
            .topic(Topics.ORDER_FULFILLMENT, TopicOptions.builder()
                .ordering(Ordering.SINGULAR)
                .concurrency(4)
                .batchSize(10)
                .pollInterval(Duration.ofMillis(25))
                .build(), orderHandlers::handleOrderFulfillment)
            .topic(Topics.ORDER_DIGEST, TopicOptions.builder()
                .concurrency(1)
                .batchSize(1)
                .pollInterval(Duration.ofMillis(25))
                .build(), task -> {
                digestsSent.add(task.payload());
                return Decision.success();
            });
    }

    @Bean
    RecurringSchedule<String> digestSchedule() {
        return RecurringSchedule.fixedRate(
            "order-digest",
            Topics.ORDER_DIGEST,
            "digest-singleton",
            "send-digest",
            Duration.ofMillis(120)
        );
    }
}
