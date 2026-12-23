package com.example.shop;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.stereotype.Component;

/** Stands in for a payment provider: slow, away one time in five, and it charges once for each idempotency key. */
@Component
public class Payments {

    public record Receipt(String id, int cents) {}

    private static final int MOST_CENTS = 100_000;

    private final Map<String, Receipt> receipts = new ConcurrentHashMap<>();

    public Receipt charge(String idempotencyKey, int cents) throws InterruptedException {
        Thread.sleep(ThreadLocalRandom.current().nextInt(20, 200));
        if (ThreadLocalRandom.current().nextInt(5) == 0) {
            throw new IllegalStateException("The payment provider is away");
        }
        if (cents > MOST_CENTS) {
            throw new OrderFlowConfiguration.Refused("The card was declined");
        }
        return receipts.computeIfAbsent(idempotencyKey, _ -> new Receipt(UUID.randomUUID().toString(), cents));
    }

    public void refund(Receipt receipt) {
        receipts.values().remove(receipt);
    }

    public int charged() {
        return receipts.size();
    }
}
