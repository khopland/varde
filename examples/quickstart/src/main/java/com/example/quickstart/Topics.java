package com.example.quickstart;

public final class Topics {

    public record OrderPlaced(String orderId, String customerEmail, int amountCents) {}

    private Topics() {}
}
