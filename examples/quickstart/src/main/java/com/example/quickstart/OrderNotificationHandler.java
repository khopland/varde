package com.example.quickstart;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.TopicOptions;

import org.springframework.stereotype.Component;

/** Auto-discovered key-only handler for topic {@code "order-notification"}. */
@Component
public class OrderNotificationHandler implements KeyTopicHandler {

    private final List<String> notificationsSent = new CopyOnWriteArrayList<>();

    public List<String> notificationsSent() {
        return notificationsSent;
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.concurrency(2)
            .pollInterval(Duration.ofMillis(25));
    }

    @Override
    public Decision handle(String orderId) {
        notificationsSent.add(orderId);
        return Decision.success();
    }
}
