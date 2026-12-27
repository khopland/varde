package com.example.shop;

/** What the tasks of an order carry. The table {@code orders} knows how far it has come. */
public record Order(String id, String product, String email, int cents) {}
