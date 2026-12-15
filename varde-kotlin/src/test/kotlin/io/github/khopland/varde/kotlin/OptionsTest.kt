package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Ordering
import io.github.khopland.varde.Retention
import io.github.khopland.varde.RetryPolicy
import io.github.khopland.varde.TopicHealthThresholds
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.feed.FeedOptions
import io.github.khopland.varde.feed.PoisonPolicy
import io.github.khopland.varde.flow.KeyUniqueness
import io.github.khopland.varde.flow.StartOptions
import io.github.khopland.varde.flow.WorkflowOptions
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

class OptionsTest {

    @Test
    fun `topic options cover every field`() {
        val options = topicOptions {
            ordering = Ordering.SINGULAR
            blockLaneOnDeadLetter = true
            retryPolicy = RetryPolicy.none()
            concurrency = 7
            batchSize = 11
            pollInterval = 250.milliseconds
            retention = Retention.allOutcomes(3.days)
            settingsVersion = 9
            batchDeadline = 2.minutes
            listeningPollInterval = 500.milliseconds
            healthThresholds = TopicHealthThresholds.none()
        }

        assertThat(options.ordering()).isEqualTo(Ordering.SINGULAR)
        assertThat(options.blockLaneOnDeadLetter()).isTrue()
        assertThat(options.retryPolicy()).isEqualTo(RetryPolicy.none())
        assertThat(options.concurrency()).isEqualTo(7)
        assertThat(options.batchSize()).isEqualTo(11)
        assertThat(options.pollInterval()).isEqualTo(250.milliseconds)
        assertThat(options.retention()).isEqualTo(Retention.allOutcomes(3.days))
        assertThat(options.settingsVersion()).isEqualTo(9)
        assertThat(options.batchDeadline()).isEqualTo(2.minutes)
        assertThat(options.listeningPollInterval()).isEqualTo(500.milliseconds)
        assertThat(options.healthThresholds()).isEqualTo(TopicHealthThresholds.none())
    }

    @Test
    fun `topic options keep defaults`() {
        assertThat(topicOptions { }).isEqualTo(TopicOptions.defaults())
    }

    @Test
    fun `feed options cover every field`() {
        val options = feedOptions {
            pageSize = 50
            pollInterval = 3.seconds
            concurrency = 2
            poisonPolicy = PoisonPolicy.DEAD_LETTER
        }

        assertThat(options).isEqualTo(FeedOptions(50, 3.seconds, 2, PoisonPolicy.DEAD_LETTER))
    }

    @Test
    fun `feed options keep defaults`() {
        assertThat(feedOptions { }).isEqualTo(FeedOptions.defaults())
    }

    @Test
    fun `workflow options cover every field`() {
        val options = workflowOptions {
            concurrency = 3
            keyUniqueness = KeyUniqueness.WHILE_OPEN
            retention = 14.days
            version = 4
            activationDeadline = 30.seconds
            retryPolicy = RetryPolicy.none()
        }

        assertThat(options.concurrency()).isEqualTo(3)
        assertThat(options.keyUniqueness()).isEqualTo(KeyUniqueness.WHILE_OPEN)
        assertThat(options.retention()).isEqualTo(14.days)
        assertThat(options.version()).isEqualTo(4)
        assertThat(options.activationDeadline()).isEqualTo(30.seconds)
        assertThat(options.retryPolicy()).isEqualTo(RetryPolicy.none())
    }

    @Test
    fun `workflow options keep defaults`() {
        assertThat(workflowOptions { }).isEqualTo(WorkflowOptions.defaults())
    }

    @Test
    fun `start options cover every field`() {
        val options = startOptions {
            keyUniqueness = KeyUniqueness.WHILE_OPEN
            delay = 5.seconds
        }

        assertThat(options.keyUniqueness()).isEqualTo(KeyUniqueness.WHILE_OPEN)
        assertThat(options.delay()).isEqualTo(5.seconds)
        assertThat(options.runAt()).isNull()
        assertThat(startOptions { }).isEqualTo(StartOptions.defaults())
    }
}
