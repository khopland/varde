package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.Task
import io.github.khopland.varde.TaskTimeoutException
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.jackson.JacksonPayloadCodecs
import java.time.Duration
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.RegisterExtension
import tools.jackson.databind.json.JsonMapper

class VardeKotlinSuspendTest {

    data class WorkItem(val id: String, val value: Int)
    class NonRetryableException(message: String) : RuntimeException(message)

    private val mapper = JsonMapper.builder().findAndAddModules().build()

    private val concurrentTopic = topicRef<WorkItem>("kt-suspend-concurrent")
    private val classHandlerTopic = topicRef<WorkItem>("kt-suspend-class")
    private val retryTopic = topicRef<String>("kt-suspend-retry")
    private val timeoutTopic = topicRef<String>("kt-suspend-timeout")
    private val classBatchTopic = topicRef<WorkItem>("kt-suspend-batch-class")
    private val batchTopic = topicRef<WorkItem>("kt-suspend-batch")
    private val followUpTopic = topicRef<String>("kt-suspend-followup")

    private val concurrentResults = CopyOnWriteArrayList<String>()
    private val classHandlerResults = CopyOnWriteArrayList<String>()
    private val followUpResults = CopyOnWriteArrayList<String>()
    private val batchResults = CopyOnWriteArrayList<String>()
    private val classBatchResults = CopyOnWriteArrayList<String>()
    private val retryAttempts = AtomicInteger()

    private val timeoutStarted = CountDownLatch(1)
    private val timeoutCancelled = CountDownLatch(1)

    inner class ClassBasedSuspendHandler : SuspendTopicHandler<WorkItem>() {
        override fun topic(): TopicRef<WorkItem> = classHandlerTopic

        override fun configure(options: TopicOptions.Builder) {
            options.concurrency(4)
        }

        override suspend fun handleSuspending(task: Task<WorkItem>): Decision {
            val item = task.requirePayload()
            val computed = withContext(Dispatchers.Default) {
                item.value * 3
            }
            classHandlerResults += "${item.id}=$computed"
            task.push(followUpTopic, item.id, "from-class:$computed")
            return Decision.success()
        }
    }

    inner class ClassBasedSuspendBatchHandler : SuspendBatchTopicHandler<WorkItem>() {
        override fun topic(): TopicRef<WorkItem> = classBatchTopic

        override fun configure(options: TopicOptions.Builder) {
            options.batchSize(10)
        }

        override suspend fun handleSuspending(batch: List<Task<WorkItem>>): Map<Long, Decision> {
            delay(1)
            return batch.associate { task ->
                val item = task.requirePayload()
                classBatchResults += "${item.id}:${item.value}"
                task.id() to Decision.success()
            }
        }
    }

    @JvmField
    @RegisterExtension
    val vardeExt = vardeExtension(manualProcessing = true) {
        codecs(JacksonPayloadCodecs(mapper))

        suspendTopic(concurrentTopic) { task ->
            val item = task.requirePayload()
            val first = async {
                delay(1)
                item.value + 10
            }
            val second = async {
                delay(1)
                item.value * 2
            }
            val sum = first.await() + second.await()
            concurrentResults += "${item.id}:$sum"
            // TopicScope remains bound on Varde's virtual thread across suspension
            Decision.next(followUpTopic, item.id, "from-lambda:$sum")
        }

        handler(ClassBasedSuspendHandler())
        handler(ClassBasedSuspendBatchHandler())

        suspendTopic(
            retryTopic,
            options = {
                retryPolicy {
                    maxAttempts(3)
                    initialDelay(Duration.ofSeconds(1))
                    maxDelay(Duration.ofSeconds(5))
                    deadLetterAt<NonRetryableException>()
                }
            },
        ) { task ->
            val mode = task.requirePayload()
            delay(1)
            when (mode) {
                "flaky" -> {
                    val attempt = retryAttempts.incrementAndGet()
                    if (attempt < 3) {
                        error("transient failure #$attempt")
                    }
                    Decision.success("recovered-on-$attempt")
                }
                "fatal" -> throw NonRetryableException("invalid payload")
                else -> Decision.success()
            }
        }

        suspendTopic(
            timeoutTopic,
            options = {
                executionTimeout(Duration.ofMillis(100))
                retryPolicy {
                    maxAttempts(1)
                }
            },
        ) {
            try {
                timeoutStarted.countDown()
                CompletableDeferred<Unit>().await()
                Decision.success()
            } finally {
                timeoutCancelled.countDown()
            }
        }

        suspendBatchTopic(batchTopic, options = { batchSize(10) }) { tasks ->
            val decisions = tasks.map { task ->
                async {
                    delay(1)
                    val item = task.requirePayload()
                    if (item.value < 0) {
                        task.id() to Decision.filtered("negative")
                    } else {
                        batchResults += "${item.id}:${item.value}"
                        task.id() to Decision.success()
                    }
                }
            }.awaitAll()
            decisions.toMap()
        }

        handler(topicHandler(followUpTopic) { task ->
            followUpResults += "${task.identifier()}=${task.requirePayload()}"
            Decision.success()
        })
    }

    @Test
    fun `suspendHandler supports delay, async structured concurrency, and TopicScope`() {
        val varde = vardeExt.varde()
        val tester = vardeExt.tester()

        varde.push(concurrentTopic, "w-1", WorkItem("w-1", 5))
        tester.drain(concurrentTopic)
        tester.drain(followUpTopic)

        assertThat(concurrentResults).containsExactly("w-1:25")
        assertThat(followUpResults).containsExactly("w-1=from-lambda:25")
    }

    @Test
    fun `SuspendTopicHandler runs across dispatchers and stages follow-ups`() {
        val varde = vardeExt.varde()
        val tester = vardeExt.tester()

        varde.push(classHandlerTopic, "c-1", WorkItem("c-1", 7))
        tester.drain(classHandlerTopic)
        tester.drain(followUpTopic)

        assertThat(classHandlerResults).containsExactly("c-1=21")
        assertThat(followUpResults).containsExactly("c-1=from-class:21")
    }

    @Test
    fun `suspendHandler honors retryPolicy retries and deadLetterAt classification`() {
        val varde = vardeExt.varde()
        val tester = vardeExt.tester()

        varde.push(retryTopic, "r-flaky", "flaky")
        varde.push(retryTopic, "r-fatal", "fatal")
        tester.drain(retryTopic)

        assertThat(retryAttempts.get()).isEqualTo(3)
        tester.assertSucceeded(retryTopic, "r-flaky")
        tester.assertDeadLettered(retryTopic, "r-fatal") { error ->
            error.contains("NonRetryableException")
        }
        val fatalErrors = varde.admin().attemptErrors(tester.task(retryTopic, "r-fatal").taskId())
        assertThat(fatalErrors).hasSize(1)
    }

    @Test
    fun `executionTimeout interrupts virtual thread and cooperatively cancels coroutine`() {
        val varde = vardeExt.varde()
        val tester = vardeExt.tester()

        varde.push(timeoutTopic, "t-1", "hang")
        tester.drain(timeoutTopic)

        assertThat(timeoutStarted.await(5, TimeUnit.SECONDS)).isTrue()
        assertThat(timeoutCancelled.await(5, TimeUnit.SECONDS)).isTrue()

        val summary = tester.assertDeadLettered(timeoutTopic, "t-1")
        val errors = varde.admin().attemptErrors(summary.taskId())
        assertThat(errors).hasSize(1)
        assertThat(errors.single().error()).contains(TaskTimeoutException::class.java.simpleName)
    }

    @Test
    fun `suspendBatchHandler processes batch concurrently and honors per-task decisions`() {
        val varde = vardeExt.varde()
        val tester = vardeExt.tester()

        varde.push(batchTopic, "b-1", WorkItem("b-1", 10))
        varde.push(batchTopic, "b-2", WorkItem("b-2", -1))
        varde.push(batchTopic, "b-3", WorkItem("b-3", 20))
        tester.drain(batchTopic)

        assertThat(batchResults).containsExactlyInAnyOrder("b-1:10", "b-3:20")
        tester.assertSucceeded(batchTopic, "b-1")
        tester.assertFiltered(batchTopic, "b-2", "negative")
        tester.assertSucceeded(batchTopic, "b-3")

        varde.push(classBatchTopic, "cb-1", WorkItem("cb-1", 42))
        tester.drain(classBatchTopic)
        assertThat(classBatchResults).containsExactly("cb-1:42")
    }

    @Test
    fun `interrupting a virtual thread running suspendHandler cancels cleanly and throws InterruptedException`() {
        val started = CountDownLatch(1)
        val finallyRan = AtomicBoolean(false)
        val thrown = AtomicReference<Throwable?>()

        val handler = suspendHandler(topicRef<String>("kt-interrupt-unit")) {
            try {
                started.countDown()
                CompletableDeferred<Unit>().await()
                Decision.success()
            } finally {
                finallyRan.set(true)
            }
        }

        val worker = Thread.ofVirtual().start {
            try {
                testTask(handler.topic(), "i-1", "x").run(handler)
            } catch (t: Throwable) {
                thrown.set(t)
            }
        }

        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue()
        worker.interrupt()
        worker.join(Duration.ofSeconds(5))

        assertThat(worker.isAlive).isFalse()
        assertThat(finallyRan.get()).isTrue()
        assertThat(thrown.get()).isInstanceOf(InterruptedException::class.java)
    }

    @Test
    fun `topic-less suspendHandler and suspendBatchHandler work with TestTask`() {
        val single = suspendHandler<String> { task ->
            delay(1)
            Decision.success(task.requirePayload())
        }
        assertThat(testTask("s-1", "ok").run(single)).isEqualTo(Decision.success("ok"))

        val batch = suspendBatchHandler<String> { tasks ->
            tasks.associate { it.id() to Decision.success(it.requirePayload()) }
        }
        val t1 = testTask("b-1", "one")
        val t2 = testTask("b-2", "two")
        val result = batch.handle(listOf(t1, t2))
        assertThat(result).containsEntry(t1.id(), Decision.success("one"))
        assertThat(result).containsEntry(t2.id(), Decision.success("two"))

        assertThatThrownBy {
            testTask("bad", "x").run(suspendHandler { throw NonRetryableException("boom") })
        }.isInstanceOf(NonRetryableException::class.java)
    }
}
