package com.example.quickstart;

import java.time.Duration;
import java.time.Year;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopic;
import io.github.khopland.varde.KeyTopicFamily;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeBinding;
import io.github.khopland.varde.recurring.RecurringSchedule;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Declares lightweight Varde v2 topic handles as Spring beans (which producers/services inject
 * directly) and mounts all handlers separately in a {@link VardeBinding} bean auto-collected by
 * {@code VardeLifecycle} with zero circular dependencies.
 */
@Configuration
public class QuickstartConfig {

    private final List<String> digestsSent = new CopyOnWriteArrayList<>();

    public List<String> digestsSent() {
        return digestsSent;
    }

    @Bean
    Topic<Topics.OrderPlaced> orderFulfillmentTopic(Varde varde) {
        return varde.topic("order-fulfillment", Topics.OrderPlaced.class, TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .concurrency(4)
            .batchSize(10)
            .pollInterval(Duration.ofMillis(25))
            .build());
    }

    @Bean
    KeyTopic orderNotificationTopic(Varde varde) {
        return varde.keyTopic("order-notification", TopicOptions.builder()
            .concurrency(2)
            .pollInterval(Duration.ofMillis(25))
            .build());
    }

    @Bean
    KeyTopicFamily<Year> yearlyArchiveTopic(Varde varde) {
        return varde.yearlyKeyTopic("order-archive")
            .options(TopicOptions.builder()
                .concurrency(1)
                .pollInterval(Duration.ofMillis(25))
                .build())
            .keys(Year.now());
    }

    @Bean
    Topic<String> orderDigestTopic(Varde varde) {
        return varde.topic("order-digest", String.class, TopicOptions.builder()
            .concurrency(1)
            .batchSize(1)
            .pollInterval(Duration.ofMillis(25))
            .build());
    }

    @Bean
    VardeBinding quickstartBindings(
        Topic<Topics.OrderPlaced> orderFulfillmentTopic,
        KeyTopic orderNotificationTopic,
        KeyTopicFamily<Year> yearlyArchiveTopic,
        Topic<String> orderDigestTopic,
        OrderHandlers orderHandlers
    ) {
        return VardeBinding.of(
            orderFulfillmentTopic.handle(orderHandlers::handleOrderFulfillment),
            orderNotificationTopic.handle(orderHandlers::handleOrderNotification),
            yearlyArchiveTopic.handle(orderHandlers::handleYearlyArchive),
            orderDigestTopic.handle(task -> {
                digestsSent.add(task.payload());
                return Decision.success();
            })
        );
    }

    @Bean
    RecurringSchedule<String> digestSchedule(Topic<String> orderDigestTopic) {
        return RecurringSchedule.fixedRate(
            "order-digest",
            orderDigestTopic.ref(),
            "digest-singleton",
            "send-digest",
            Duration.ofMinutes(5)
        );
    }
}
