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

/** Auto-discovered handler for recurring topic {@code "order-digest"}. */
@Component
public class OrderDigestHandler implements TopicHandler<String> {

    public static final TopicRef<String> TOPIC = TopicRef.of("order-digest", String.class);

    private final List<String> digestsSent = new CopyOnWriteArrayList<>();

    public List<String> digestsSent() {
        return digestsSent;
    }

    @Override
    public TopicRef<String> topic() {
        return TOPIC;
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.concurrency(1)
            .batchSize(1)
            .pollInterval(Duration.ofMillis(25));
    }

    @Override
    public Decision handle(Task<String> task) {
        digestsSent.add(task.payload());
        return Decision.success();
    }
}
