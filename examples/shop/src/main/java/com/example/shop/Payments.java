package com.example.shop;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.stereotype.Component;

/** Stands in for a payment provider: slow, away one time in five, and it charges once for each idempotency key. */
@Component
public class Payments {

    /** Trying again does not help. */
    public static final class Declined extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Declined() {
            super("The card was declined");
        }
    }

    private static final int MOST_CENTS = 100_000;

    private final Map<String, Integer> charges = new ConcurrentHashMap<>();

    public void charge(String idempotencyKey, int cents) throws InterruptedException {
        Thread.sleep(ThreadLocalRandom.current().nextInt(20, 200));
        if (ThreadLocalRandom.current().nextInt(5) == 0) {
            throw new IllegalStateException("The payment provider is away");
        }
        if (cents > MOST_CENTS) {
            throw new Declined();
        }
        charges.putIfAbsent(idempotencyKey, cents);
    }

    public int charged() {
        return charges.size();
    }
}
