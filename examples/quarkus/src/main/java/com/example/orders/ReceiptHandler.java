package com.example.orders;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeName;

import io.quarkus.logging.Log;
import jakarta.inject.Singleton;

/** Sends receipts. A handler can be a bean of its own too, whose class is the topic. */
@Singleton
@VardeName("receipt")
public class ReceiptHandler implements KeyTopicHandler {

    private final List<String> sent = new CopyOnWriteArrayList<>();

    public List<String> sent() {
        return sent;
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.concurrency(2);
    }

    @Override
    public Decision handle(String orderId) {
        Log.infof("Receipt for order %s", orderId);
        sent.add(orderId);
        return Decision.success();
    }
}
