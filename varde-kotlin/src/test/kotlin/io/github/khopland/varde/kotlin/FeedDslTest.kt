package io.github.khopland.varde.kotlin

import io.github.khopland.varde.TaskDraft
import io.github.khopland.varde.feed.PoisonPolicy
import io.github.khopland.varde.feed.source.CursorCodec
import io.github.khopland.varde.feed.source.CursorSource
import io.github.khopland.varde.feed.source.Page
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Duration

class FeedDslTest {

    data class Item(val id: String, val title: String?)

    private fun emptySource(): CursorSource<Item, Long> = object : CursorSource<Item, Long> {
        override fun cursors(): CursorCodec<Long> = CursorCodec.number()
        override fun beginning(partition: String): Long = 0L
        override fun read(partition: String, cursor: Long, max: Int): Page<Item, Long> = Page.empty(cursor)
    }

    @Test
    fun `records a feed with filter, route and poll interval`() {
        val titles = topicRef<String>("titles")

        val root = FeedDslRoot().apply {
            feed("releases", emptySource()) {
                filter { it.title != null }
                to(titles, Item::id, Item::title)
                options { pollInterval = 1.minutes }
            }
        }

        val feed = root.feeds.single()
        assertThat(feed.name()).isEqualTo("releases")
        assertThat(feed.targets().map { it.name() }).containsExactly("titles")
        assertThat(feed.options().pollInterval()).isEqualTo(Duration.ofMinutes(1))
    }

    @Test
    fun `records several feeds`() {
        val root = FeedDslRoot().apply {
            feed("releases", emptySource()) { to(topicRef("releases"), Item::id) }
            feed("other", emptySource()) { to(topicRef("other"), Item::id) }
        }

        assertThat(root.feeds.map { it.name() }).containsExactly("releases", "other")
    }

    @Test
    fun `toDraft exposes the whole TaskDraft builder`() {
        val drafts = topicRef<Item>("drafts")

        val root = FeedDslRoot().apply {
            feed("releases", emptySource()) {
                toDraft(drafts) { item ->
                    TaskDraft.builder(drafts, item.id)
                        .payload(item)
                        .dedupKey("release-${item.id}")
                        .build()
                }
            }
        }

        assertThat(root.feeds.single().targets().map { it.name() }).containsExactly("drafts")
    }

    @Test
    fun `route can fan out to several drafts`() {
        val releases = topicRef<Item>("releases")
        val audit = topicRef<String>("audit")

        val root = FeedDslRoot().apply {
            feed("releases", emptySource()) {
                route { item ->
                    listOf(
                        TaskDraft.of(releases, item.id, item),
                        TaskDraft.of(audit, item.id, item.title ?: item.id),
                    )
                }
            }
        }

        assertThat(root.feeds.single().name()).isEqualTo("releases")
    }

    @Test
    fun `options block covers every feed option`() {
        val root = FeedDslRoot().apply {
            feed("releases", emptySource()) {
                options {
                    pageSize = 25
                    pollInterval = 2.seconds
                    concurrency = 3
                    poisonPolicy = PoisonPolicy.HALT
                }
                to(topicRef("releases"), Item::id)
            }
        }

        val options = root.feeds.single().options()
        assertThat(options.pageSize()).isEqualTo(25)
        assertThat(options.pollInterval()).isEqualTo(2.seconds)
        assertThat(options.concurrency()).isEqualTo(3)
        assertThat(options.poisonPolicy()).isEqualTo(PoisonPolicy.HALT)
    }

    @Test
    fun `options merge into the current set instead of resetting`() {
        val root = FeedDslRoot().apply {
            feed("releases", emptySource()) {
                options { pageSize = 50 }
                options { concurrency = 2 }
                to(topicRef("releases"), Item::id)
            }
        }

        val options = root.feeds.single().options()
        assertThat(options.pageSize()).isEqualTo(50)
        assertThat(options.concurrency()).isEqualTo(2)
    }

    @Test
    fun `a feed with no sink is rejected at declaration time`() {
        assertThatThrownBy {
            FeedDslRoot().apply {
                feed("releases", emptySource()) { filter { it.title != null } }
            }
        }.isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("no sink")
    }

    @Test
    fun `duplicate feed names are rejected early`() {
        assertThatThrownBy {
            FeedDslRoot().apply {
                feed("releases", emptySource()) { to(topicRef("releases"), Item::id) }
                feed("releases", emptySource()) { to(topicRef("releases"), Item::id) }
            }
        }.isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("releases")
    }
}
