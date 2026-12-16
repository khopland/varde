package io.github.khopland.varde.kotlin

import io.github.khopland.varde.recurring.RecurringSchedule
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

class SpringConfigurerTest {

    private val digest: Topic<String> = Topic("digest")

    @Test
    fun `the recurring configurer collects every schedule`() {
        val configurer = vardeRecurring {
            fixedRate("nightly", digest, "daily", 1.days)
            cron("weekly", digest, "weekly", "0 6 * * 1")
        }

        val collected = mutableListOf<RecurringSchedule<*>>()
        configurer.configure { collected += it }

        assertThat(collected.map { it.name() }).containsExactly("nightly", "weekly")
    }
}
