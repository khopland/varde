package io.github.khopland.varde.kotlin

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.ZoneId

class RecurringDslTest {

    private val digest = topicRef<String>("digest")

    @Test
    fun `fixed rate schedules keep their settings`() {
        val dsl = RecurringDsl().apply {
            fixedRate("nightly", digest, "daily", 1.days, "hello", mapOf("trace" to "abc"))
        }

        val schedule = dsl.schedules.single()
        assertThat(schedule.name()).isEqualTo("nightly")
        assertThat(schedule.topic()).isEqualTo(digest)
        assertThat(schedule.identifier()).isEqualTo("daily")
        assertThat(schedule.payload()).isEqualTo("hello")
        assertThat(schedule.headers()).containsEntry("trace", "abc")
        assertThat(schedule.interval()).isEqualTo(1.days)
        assertThat(schedule.cron()).isNull()
    }

    @Test
    fun `cron schedules parse the expression and keep the zone`() {
        val dsl = RecurringDsl().apply {
            cron("weekly", digest, "weekly", "0 6 * * 1", ZoneId.of("Europe/Oslo"))
        }

        val schedule = dsl.schedules.single()
        assertThat(schedule.cron()).isNotNull()
        assertThat(schedule.interval()).isNull()
        assertThat(schedule.zone()).isEqualTo(ZoneId.of("Europe/Oslo"))
    }

    @Test
    fun `duplicate schedule names are rejected early`() {
        assertThatThrownBy {
            RecurringDsl().apply {
                fixedRate("nightly", digest, "daily", 1.days)
                fixedRate("nightly", digest, "daily", 2.days)
            }
        }.isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("nightly")
    }
}
