package com.example.quickstart;

import io.github.khopland.varde.TopicRef;

public final class Topics {

    public record OrderPlaced(String orderId, String customerEmail, int amountCents) {}

    public static final TopicRef<OrderPlaced> ORDER_FULFILLMENT =
        TopicRef.of("order-fulfillment", OrderPlaced.class);

    public static final TopicRef<String> ORDER_DIGEST =
        TopicRef.of("order-digest", String.class);

    private Topics() {}
}
