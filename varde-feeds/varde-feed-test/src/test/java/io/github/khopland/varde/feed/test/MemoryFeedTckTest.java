package io.github.khopland.varde.feed.test;

import java.util.ArrayList;
import java.util.List;

import io.github.khopland.varde.feed.source.CursorSource;

class MemoryFeedTckTest extends CursorSourceTck<String, Long> {

    @Override
    protected CursorSource<String, Long> newSource() {
        return MemoryFeed.of();
    }

    @Override
    protected List<String> append(CursorSource<String, Long> source, String partition, int count) {
        MemoryFeed<String> feed = (MemoryFeed<String>) source;
        List<String> ids = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            String id = "item-" + i;
            ids.add(id);
        }
        feed.appendTo(partition, ids);
        return ids;
    }

    @Override
    protected String id(String entry) {
        return entry;
    }
}
