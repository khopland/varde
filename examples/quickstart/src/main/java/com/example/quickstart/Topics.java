package com.example.quickstart;

import io.github.khopland.varde.TopicRef;

/** The queues of the application, each with a name and the type of its payload. */
public final class Topics {

    public static final TopicRef<OrderPlaced> ORDERS = TopicRef.of("orders", OrderPlaced.class);
    /** The identifier of the task, which is the order's id, says all there is to say. */
    public static final TopicRef<Void> RECEIPTS = TopicRef.keyOnly("receipts");
    public static final TopicRef<Void> DAILY_REPORT = TopicRef.keyOnly("daily-report");

    private Topics() {}
}
