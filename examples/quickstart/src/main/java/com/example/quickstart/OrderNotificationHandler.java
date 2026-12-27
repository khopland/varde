package com.example.quickstart;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

import org.springframework.stereotype.Component;

/** Auto-discovered key-only handler for topic {@code "order-notification"}. */
@Component
public class OrderNotificationHandler implements TopicHandler<Void> {

    public static final TopicRef<Void> TOPIC = TopicRef.keyOnly("order-notification");

    private final List<String> notificationsSent = new CopyOnWriteArrayList<>();

    public List<String> notificationsSent() {
        return notificationsSent;
    }

    @Override
    public TopicRef<Void> topic() {
        return TOPIC;
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.concurrency(2)
            .pollInterval(Duration.ofMillis(25));
    }

    @Override
    public Decision handle(Task<Void> task) {
        notificationsSent.add(task.identifier());
        return Decision.success();
    }
}
