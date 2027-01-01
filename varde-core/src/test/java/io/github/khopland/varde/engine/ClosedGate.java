package io.github.khopland.varde.engine;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.TopicExtension;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

/** Lets no topic claim anything for an hour. */
final class ClosedGate implements TopicExtension {

    /** How often a slot has asked it. */
    final AtomicInteger asked = new AtomicInteger();

    @Override
    public String name() {
        return "closed";
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        return _ -> {
            asked.incrementAndGet();
            return ClaimGate.ClaimPermit.defer(Duration.ofHours(1));
        };
    }
}
