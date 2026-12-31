package com.example.quickstart;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicRef;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Would send the customer a receipt. If it throws, the task is tried again later. */
@Component
public class ReceiptsHandler implements TopicHandler<Void> {

    private static final Logger log = LoggerFactory.getLogger(ReceiptsHandler.class);

    @Override
    public TopicRef<Void> topic() {
        return Topics.RECEIPTS;
    }

    @Override
    public Decision handle(Task<Void> task) {
        log.info("Sent the receipt for order {}", task.identifier());
        return Decision.success();
    }
}
