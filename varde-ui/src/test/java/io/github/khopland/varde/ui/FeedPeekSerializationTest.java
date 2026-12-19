package io.github.khopland.varde.ui;

import java.util.List;

import io.github.khopland.varde.feed.PeekPage;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class FeedPeekSerializationTest {

    /** An entry Jackson can't serialize: its only property throws. */
    static final class Unserializable {
        public String getValue() {
            throw new IllegalStateException("no JSON for you");
        }

        @Override
        public String toString() {
            return "unserializable-entry";
        }
    }

    @Test
    void writesSerializableEntriesAsJson() {
        String json = FeedsUiHandler.serializePeekPage(
            new PeekPage<>("numbers", "a", "c0", List.of(1, 2), "c2", false));
        assertThat(json).contains("\"entries\":[1,2]");
    }

    @Test
    void fallsBackToToStringForEntriesJacksonCannotWrite() {
        String json = FeedsUiHandler.serializePeekPage(
            new PeekPage<>("numbers", "a", "c0", List.of(new Unserializable()), "c1", true));
        assertThat(json)
            .contains("\"entries\":[\"unserializable-entry\"]")
            .contains("\"nextCursor\":\"c1\"")
            .contains("\"more\":true");
    }
}
