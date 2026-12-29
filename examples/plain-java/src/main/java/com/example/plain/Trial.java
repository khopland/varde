package com.example.plain;

import java.time.Duration;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Signal;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

/** A customer's trial: ends when they pay, or after two weeks. Nothing runs or is held in memory while it waits. */
final class Trial implements TopicHandler<Void> {

    static final TopicRef<Void> TOPIC = TopicRef.keyOnly("trial");
    /** Brings the plan that the customer pays for. */
    static final SignalRef<String> PAID = SignalRef.of(TOPIC, "paid", String.class);
    static final Duration LENGTH = Duration.ofDays(14);

    @Override
    public TopicRef<Void> topic() {
        return TOPIC;
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.replaceable(true); // lets signals find the trial by the customer's address
    }

    /** Runs when the trial begins, and again when it is over. */
    @Override
    public Decision handle(Task<Void> task) {
        return switch (task.signal(PAID)) {
            case Signal.NotYet<String> _ -> Decision.waitFor(PAID, LENGTH);
            case Signal.Received<String>(var plan) -> mail("Thank you for choosing " + plan);
            case Signal.TimedOut<String> _ -> mail("Your trial has ended");
        };
    }

    private static Decision mail(String subject) {
        return Decision.next(WelcomeMail.TOPIC, new WelcomeMail.Mail(subject));
    }
}
