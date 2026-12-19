package io.github.khopland.varde.feed.test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import io.github.khopland.varde.feed.source.AckSource;

class MemoryQueueTckTest extends AckSourceTck<String, Long> {

    @Override
    protected AckSource<String, Long> newSource() {
        return MemoryQueue.of(Duration.ofSeconds(30));
    }

    @Override
    protected List<String> send(AckSource<String, Long> source, int count) {
        MemoryQueue<String> queue = (MemoryQueue<String>) source;
        List<String> ids = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            String id = "msg-" + i;
            ids.add(id);
        }
        queue.sendAll(ids);
        return ids;
    }

    @Override
    protected String id(String entry) {
        return entry;
    }
}
