package com.example.quickstart;

/** The payload of a task: stored as JSON. */
public record OrderPlaced(String orderId, String email, int amountCents) {}
