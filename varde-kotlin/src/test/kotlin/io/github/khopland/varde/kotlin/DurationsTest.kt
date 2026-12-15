package io.github.khopland.varde.kotlin

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Duration

class DurationsTest {

    @Test
    fun `int literals map to java durations`() {
        assertThat(250.milliseconds).isEqualTo(Duration.ofMillis(250))
        assertThat(30.seconds).isEqualTo(Duration.ofSeconds(30))
        assertThat(5.minutes).isEqualTo(Duration.ofMinutes(5))
        assertThat(2.hours).isEqualTo(Duration.ofHours(2))
        assertThat(7.days).isEqualTo(Duration.ofDays(7))
    }

    @Test
    fun `long literals map to java durations`() {
        assertThat(250L.milliseconds).isEqualTo(Duration.ofMillis(250))
        assertThat(30L.seconds).isEqualTo(Duration.ofSeconds(30))
        assertThat(5L.minutes).isEqualTo(Duration.ofMinutes(5))
        assertThat(2L.hours).isEqualTo(Duration.ofHours(2))
        assertThat(7L.days).isEqualTo(Duration.ofDays(7))
    }
}
