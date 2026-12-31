package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.HeaderKey
import io.github.khopland.varde.RetryPolicy
import io.github.khopland.varde.Retention
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.VardeAdmin.QueueState
import io.github.khopland.varde.junit.VardeExtension
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay as suspendFor
import kotlinx.coroutines.yield
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.RegisterExtension

class VardeKotlinDurationsTest {

    private val mail = topicRef<String>("kt-mail")
    private val receipts = topicRef<String>("kt-mail-receipts")
    private val tenants = CopyOnWriteArrayList<String?>()

    @JvmField
    @RegisterExtension
    val vardeExt: VardeExtension = vardeExtension(manualProcessing = true) {
        heartbeatInterval(1.seconds)
        nodeLease(20.seconds)
        shutdownDrainTimeout(5.seconds)
        nodeRetention(1.days)
        batchRetention(2.days)
        adminHistoryRetention(3.days)
        topic(mail, options = { retention(Retention.allOutcomes(java.time.Duration.ofDays(1))) }) { task ->
            task.extendDeadline(1.hours)
            tenants += task.headerOrNull(HeaderKey.TENANT_ID)
            Decision.success()
        }
        pipeline(receipts) {
            suspendPrefetch("load") { tasks, ctx ->
                ctx.register(tasks.map { task -> async { yield(); task.requirePayload().uppercase() } }.awaitAll().sorted())
            }
            suspendWith("batch") { tasks, _ ->
                suspendFor(1.milliseconds)
                tasks.filter { it.identifier() == "skip" }.associate { it.id() to Decision.filtered("skipped") }
            }
            suspendDoEach("stage") { task, ctx ->
                yield()
                vardeExt.varde().push(mail, task.identifier(), ctx.require<List<String>>().joinToString())
            }
            suspendWithEach("each") { task, _ ->
                yield()
                if (task.identifier() == "bad") Decision.deadLetter("bad") else Decision.success()
            }
        }
    }

    @Test
    fun `options, retries and retention take Kotlin durations`() {
        val options = topicOptions {
            pollInterval(3.seconds)
            listeningPollInterval(4.seconds)
            batchDeadline(5.minutes)
            executionTimeout(6.seconds)
            batchWait(70.milliseconds)
            retryPolicy {
                initialDelay(1.seconds)
                maxDelay(2.minutes)
                giveUpAfter(3.hours)
            }
            retention(
                Retention.defaults().withSucceeded(1.days).withFiltered(2.days).withCancelled(3.days)
                    .withExpired(4.days).withDiscarded(5.days).withDeadLetters(6.days),
            )
        }
        val java = TopicOptions.builder()
            .pollInterval(3.seconds.toJavaDuration())
            .listeningPollInterval(4.seconds.toJavaDuration())
            .batchDeadline(5.minutes.toJavaDuration())
            .executionTimeout(6.seconds.toJavaDuration())
            .batchWait(70.milliseconds.toJavaDuration())
            .retryPolicy(
                RetryPolicy.builder().initialDelay(1.seconds.toJavaDuration()).maxDelay(2.minutes.toJavaDuration())
                    .giveUpAfter(3.hours.toJavaDuration()).build(),
            )
            .retention(
                Retention.defaults().withSucceeded(1.days.toJavaDuration()).withFiltered(2.days.toJavaDuration())
                    .withCancelled(3.days.toJavaDuration()).withExpired(4.days.toJavaDuration())
                    .withDiscarded(5.days.toJavaDuration()).withDeadLetters(6.days.toJavaDuration()),
            )
            .build()
        assertThat(options).usingRecursiveComparison().isEqualTo(java)
    }

    @Test
    fun `drafts and the clock take Kotlin durations`() {
        val delayed = taskDraft(mail, "a", "x") { delay(1.hours); ttl(2.hours) }
        assertThat(delayed.delay()).isEqualTo(1.hours.toJavaDuration())
        assertThat(delayed.ttl()).isEqualTo(2.hours.toJavaDuration())
        val debounced = taskDraft(mail, "b", "x") { debounce(5.seconds, 30.seconds) }
        assertThat(debounced.debounceQuietPeriod()).isEqualTo(5.seconds.toJavaDuration())
        assertThat(debounced.debounceMaxWait()).isEqualTo(30.seconds.toJavaDuration())

        val once = taskDraft(mail, "c", "x") { dedupKey("k", 5.minutes) }
        assertThat(once.dedupWindow()).isEqualTo(5.minutes.toJavaDuration())
        assertThat(retryPolicy { budget(5.minutes) }.budget()).isEqualTo(5.minutes.toJavaDuration())

        val varde = vardeExt.varde()
        varde.topic(mail).draft("c").payload("x").delay(1.hours).ttl(3.hours).push()
        assertThat(varde.admin().topic("kt-mail").queuedTasks(QueueState.SCHEDULED, 0, 10)).hasSize(1)
        vardeExt.advanceClock(30.minutes)
        assertThat(varde.admin().topic("kt-mail").stats().scheduled()).isEqualTo(1)
        vardeExt.tester().advanceClock(31.minutes)
        vardeExt.tester().drain(mail)
        vardeExt.tester().assertSucceeded(mail, "c")
    }

    @Test
    fun `withHeader returns the result, passes on what is thrown, and sets the header of pushes`() {
        val varde = vardeExt.varde()
        val pushed = withHeader(HeaderKey.TENANT_ID, "acme") { varde.push(mail, "in", "x") }
        assertThat(pushed!!.taskId()).isPositive()
        varde.push(mail, "out", "x")
        vardeExt.tester().drain(mail)
        assertThat(tenants).containsExactlyInAnyOrder("acme", null)

        assertThatThrownBy { withHeader(HeaderKey.TENANT_ID, "acme") { throw java.io.IOException("no") } }
            .isInstanceOf(java.io.IOException::class.java)
    }

    @Test
    fun `suspending pipeline steps decide, prefetch and stage`() {
        val varde = vardeExt.varde()
        for (id in listOf("a", "b", "skip", "bad")) {
            varde.push(receipts, id, id)
        }
        val tester = vardeExt.tester()
        tester.drainOnly(receipts)
        tester.assertSucceeded(receipts, "a")
        tester.assertSucceeded(receipts, "b")
        tester.assertFiltered(receipts, "skip", "skipped")
        assertThat(varde.admin().topic("kt-mail-receipts").stats().deadLetter()).isEqualTo(1)
        assertThat(varde.admin().topic("kt-mail").queuedTasks(null, 0, 10).map { it.identifier() })
            .`as`("The push of a step is staged, so that of the dead letter is gone").containsExactlyInAnyOrder("a", "b")
    }
}
