package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.HeaderKey
import io.github.khopland.varde.Ordering
import io.github.khopland.varde.PushResult
import io.github.khopland.varde.Signal
import io.github.khopland.varde.Task
import io.github.khopland.varde.jackson.JacksonPayloadCodecs
import io.github.khopland.varde.junit.VardeTester
import java.time.Duration
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.yield
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.RegisterExtension
import tools.jackson.databind.json.JsonMapper

class VardeKotlinRefsAndDslTest {

    data class Order(val orderId: String, val amountCents: Int)
    data class LineItem(val sku: String, val qty: Int)
    data class Payment(val reference: String, val paidCents: Int)
    data class ChargeReceipt(val id: String, val items: List<LineItem>)

    private val mapper = JsonMapper.builder().findAndAddModules().build()

    private val ordersTopic = topicRef<Order>("kt-orders")
    private val itemsTopic = topicRef<List<LineItem>>("kt-items")
    private val itemMapTopic = topicRef<Map<String, LineItem>>("kt-item-map")
    private val recalcTopic = keyTopicRef("kt-recalc")
    private val downstreamTopic = topicRef<Order>("kt-downstream")
    private val paidSignal = signalRef<Payment>(ordersTopic, "paid")
    private val approvedSignal = ordersTopic.signal("approved")
    private val traceHeader = HeaderKey.of("trace-id")

    private val receivedOrders = CopyOnWriteArrayList<Order>()
    private val receivedItemLists = CopyOnWriteArrayList<List<LineItem>>()
    private val receivedItemMaps = CopyOnWriteArrayList<Map<String, LineItem>>()
    private val receivedKeys = CopyOnWriteArrayList<String>()
    private val receivedDownstream = CopyOnWriteArrayList<Pair<String, Order>>()
    private val paidResults = CopyOnWriteArrayList<String>()
    private val onceCalls = AtomicInteger()

    @JvmField
    @RegisterExtension
    val vardeExt = vardeExtension(manualProcessing = true) {
        codecs(JacksonPayloadCodecs(mapper))
        defaultOptions {
            concurrency(4)
        }
        handler(topicHandler(ordersTopic, { replaceable(true); ordering(Ordering.SINGULAR) }) { task ->
            val order = task.requirePayload()
            when (val sig = task.signal(paidSignal)) {
                is Signal.NotYet -> Decision.waitFor(paidSignal, Duration.ofMinutes(5))
                is Signal.Received -> {
                    val payment = sig.value()!!
                    val receipt = task.once<ChargeReceipt>("charge") {
                        onceCalls.incrementAndGet()
                        ChargeReceipt(payment.reference, listOf(LineItem("sku-1", 2)))
                    }
                    receivedOrders += order
                    paidResults += "${order.orderId}:${payment.reference}:${receipt.items.first().sku}"
                    task.draft(downstreamTopic, order.orderId, order) {
                        header(traceHeader, task.headerOrNull(traceHeader) ?: "none")
                        priority(5)
                    }
                    Decision.success()
                }
                is Signal.TimedOut -> {
                    paidResults += "${order.orderId}:timed-out"
                    Decision.success()
                }
            }
        })
        handler(topicHandler(itemsTopic) { task ->
            val items: List<LineItem> = task.requirePayload()
            receivedItemLists += items
            Decision.success()
        })
        handler(topicHandler(itemMapTopic) { task ->
            val map: Map<String, LineItem> = task.requirePayload()
            receivedItemMaps += map
            Decision.success()
        })
        handler(topicHandler(recalcTopic) { task ->
            receivedKeys += task.identifier()
            Decision.success()
        })
        handler(topicHandler(downstreamTopic) { task ->
            receivedDownstream += (task.headerOrNull(traceHeader) ?: "missing") to task.requirePayload()
            Decision.success()
        })
    }

    @Test
    fun `reified topicRef round-trips concrete and generic payloads through Jackson`() {
        val varde = vardeExt.varde()
        val tester = vardeExt.tester()

        val items = listOf(LineItem("book-1", 2), LineItem("pen-9", 5))
        varde.push(itemsTopic, "cart-1", items)
        tester.drain(itemsTopic)

        assertThat(receivedItemLists).hasSize(1)
        assertThat(receivedItemLists.single()).containsExactly(
            LineItem("book-1", 2),
            LineItem("pen-9", 5),
        )
        assertThat(receivedItemLists.single().first()).isInstanceOf(LineItem::class.java)

        val itemMap = mapOf("primary" to LineItem("desk-1", 1))
        varde.push(itemMapTopic, "map-1", itemMap)
        tester.drain(itemMapTopic)

        assertThat(receivedItemMaps).hasSize(1)
        assertThat(receivedItemMaps.single()["primary"]).isEqualTo(LineItem("desk-1", 1))

        varde.draft(recalcTopic, "acct-42") {
            delay(Duration.ofSeconds(10))
        }
        tester.drain(recalcTopic)
        assertThat(receivedKeys).containsExactly("acct-42")
    }

    @Test
    fun `signalRef works with waitFor, signal delivery, timeout, and task draft`() {
        val varde = vardeExt.varde()
        val tester = vardeExt.tester()

        // Value-less signalRef check
        assertThat(approvedSignal.topic()).isEqualTo(ordersTopic)
        assertThat(approvedSignal.name()).isEqualTo("approved")
        assertThat(approvedSignal.valueType().type()).isEqualTo(Void::class.java)
        assertThat(signalRef(ordersTopic, "approved")).isEqualTo(approvedSignal)

        // Push order with header via Varde.draft DSL
        val pushed = varde.draft(ordersTopic, "ord-1", Order("ord-1", 1500)) {
            header(traceHeader, "trace-abc")
        }
        assertThat(pushed?.status()).isEqualTo(PushResult.Status.ENQUEUED)

        // First drain parks the task waiting for signal
        tester.drain(ordersTopic)
        assertThat(paidResults).isEmpty()

        // Signal delivers payment; task resumes, runs task.once, and stages downstream draft
        val delivered = varde.signal(paidSignal, "ord-1", Payment("pay-7", 1500))
        assertThat(delivered).isEqualTo(1)

        tester.claimOnly(ordersTopic) {
            tester.drainOnly(ordersTopic)
        }
        assertThat(paidResults).containsExactly("ord-1:pay-7:sku-1")
        assertThat(onceCalls.get()).isEqualTo(1)
        assertThat(receivedDownstream).isEmpty()

        tester.drain(downstreamTopic)
        assertThat(receivedDownstream).containsExactly("trace-abc" to Order("ord-1", 1500))

        // Second order times out waiting for signal via movable clock
        varde.push(ordersTopic, "ord-2", Order("ord-2", 900))
        tester.drain(ordersTopic)
        tester.advanceClock(Duration.ofMinutes(6))
        tester.drain(ordersTopic)
        assertThat(paidResults).containsExactly("ord-1:pay-7:sku-1", "ord-2:timed-out")
    }

    @Test
    fun `explicit connection pusher draft commits and rolls back atomically`() {
        val varde = vardeExt.varde()
        val tester = vardeExt.tester()

        // Committed transaction
        vardeExt.dataSource().connection.use { conn ->
            conn.autoCommit = false
            val pusher = varde.on(conn)
            val result = pusher.draft(recalcTopic, "tx-committed") {
                priority(10)
                header("source", "tx")
            }
            assertThat(result.status()).isEqualTo(PushResult.Status.ENQUEUED)
            conn.commit()
            pusher.afterCommit()
        }

        // Rolled-back transaction leaves nothing enqueued
        vardeExt.dataSource().connection.use { conn ->
            conn.autoCommit = false
            val pusher = varde.on(conn)
            pusher.draft(recalcTopic, "tx-rolled-back") {
                priority(10)
            }
            conn.rollback()
        }

        tester.drain(recalcTopic)
        assertThat(receivedKeys).containsExactly("tx-committed")
    }

    @Test
    fun `draft DSL pushes once when using replace, coalesce, or coalesce merge`() {
        val statsTopic = topicRef<Int>("kt-draft-stats")
        val sinkTopic = topicRef<Int>("kt-draft-sink")
        val seenStats = CopyOnWriteArrayList<Int>()
        val seenSink = CopyOnWriteArrayList<Pair<Int, String?>>()
        val mergeCalls = AtomicInteger()
        val sumMerge = java.util.function.BinaryOperator<Int?> { existing, incoming ->
            mergeCalls.incrementAndGet()
            (existing ?: 0) + (incoming ?: 0)
        }

        val engine = varde(vardeExt.dataSource()) {
            codecs(JacksonPayloadCodecs(mapper))
            migrateSchema(false)
            topic(statsTopic, options = { replaceable(true); startPaused(true); concurrency(1) }) { task ->
                seenStats += task.requirePayload()
                // Exercise Topic.TaskPusher.draft inside a handler
                io.github.khopland.varde.TopicScope.currentOwner()!!.topic(sinkTopic).from(task)
                    .draft(task.identifier(), task.requirePayload()) {
                        priority(3)
                        header(traceHeader, "from-task-pusher")
                    }
                Decision.success()
            }
            topic(sinkTopic, options = { concurrency(1) }) { task ->
                seenSink += task.requirePayload() to task.headerOrNull(traceHeader)
                Decision.success()
            }
        }
        engine.use { eng ->
            eng.start()
            VardeTester.of(eng).use { engTester ->
                // 1) Varde.draft with coalesce(merge): first push must NOT self-merge, second merges once
                val first = eng.draft(statsTopic, "acct-1", 10) {
                    coalesce(sumMerge)
                }
                assertThat(first?.status()).isEqualTo(PushResult.Status.ENQUEUED)
                assertThat(mergeCalls.get()).isEqualTo(0)

                val second = eng.draft(statsTopic, "acct-1", 5) {
                    coalesce(sumMerge)
                }
                assertThat(second?.status()).isEqualTo(PushResult.Status.COALESCED)
                assertThat(mergeCalls.get()).isEqualTo(1)

                // 2) Topic.draft with replace(): pushes once (replaces acct-1 without cancelling itself)
                val replaced = eng.topic(statsTopic).draft("acct-1", 42) {
                    replace()
                }
                assertThat(replaced?.status()).isEqualTo(PushResult.Status.ENQUEUED)

                // 3) Varde.Pusher.draft and Topic.ConnectionPusher.draft with coalesce(merge) and full draft options
                vardeExt.dataSource().connection.use { conn ->
                    conn.autoCommit = false
                    val r1 = eng.on(conn).draft(statsTopic, "acct-2", 7) {
                        coalesce(sumMerge)
                    }
                    val r2 = eng.topic(statsTopic).on(conn).draft("acct-2", 3) {
                        priority(7)
                        ttl(Duration.ofMinutes(10))
                        header(traceHeader, "conn-header")
                        fairnessKey("tenant-1")
                        coalesce(sumMerge)
                    }
                    val r3 = eng.topic(sinkTopic).on(conn).draft("acct-dedup", 99) {
                        dedupKey("dk-1", Duration.ofMinutes(5))
                        delay(Duration.ofSeconds(1))
                        suspended("hold-check")
                    }
                    assertThat(r1.status()).isEqualTo(PushResult.Status.ENQUEUED)
                    assertThat(r2.status()).isEqualTo(PushResult.Status.COALESCED)
                    assertThat(r3.status()).isEqualTo(PushResult.Status.ENQUEUED)
                    conn.commit()
                }
                assertThat(mergeCalls.get()).isEqualTo(2)
                assertThat(eng.admin().topic(sinkTopic).stats().suspended()).isEqualTo(1)

                eng.admin().topic(statsTopic).resume()
                engTester.drain(statsTopic)
                engTester.drain(sinkTopic)
                assertThat(seenStats).containsExactlyInAnyOrder(42, 10)
                assertThat(seenSink).containsExactlyInAnyOrder(
                    42 to "from-task-pusher",
                    10 to "from-task-pusher",
                )
            }
        }
    }

    @Test
    fun `standalone varde builder, register, and Testing helpers work cleanly`() {
        val topicA = topicRef<String>("kt-reg-a")
        val topicB = topicRef<String>("kt-reg-b")
        val seen = CopyOnWriteArrayList<String>()

        val engine = varde(vardeExt.dataSource()) {
            schema("varde")
            migrateSchema(false)
            defaultOptions {
                concurrency(2)
            }
            overrideOptions(topicA) {
                concurrency(3)
            }
            topic(topicA, options = { batchSize(5) }) { task ->
                seen += "a:${task.requirePayload()}"
                Decision.success()
            }
        }
        engine.register(topicB, options = { concurrency(2) }) { task ->
            seen += "b:${task.requirePayload()}"
            Decision.success()
        }
        val topicC = topicRef<String>("kt-reg-c")
        engine.registerSuspend(topicC, { concurrency(2) }) { task ->
            yield()
            seen += "c:${task.requirePayload()}"
            Decision.success()
        }
        val topicD = topicRef<String>("kt-reg-d")
        engine.registerSuspendBatch(topicD, { batchSize(5) }) { tasks ->
            yield()
            tasks.associate { task ->
                seen += "d:${task.requirePayload()}"
                task.id() to Decision.success()
            }
        }
        engine.use {
            it.start()
            VardeTester.of(it).use { tester ->
                it.push(topicA, "1", "hello")
                it.topic(topicB).draft("2", "world") { priority(1) }
                it.push(topicC, "3", "suspend")
                it.push(topicD, "4", "batch")
                tester.drain(topicA)
                tester.drain(topicB)
                tester.drain(topicC)
                tester.drain(topicD)
            }
        }
        assertThat(seen).containsExactlyInAnyOrder("a:hello", "b:world", "c:suspend", "d:batch")

        // Builder DSL helpers & reified RetryPolicy rules
        val opts = topicOptions {
            ordering(Ordering.SINGULAR)
            concurrency(8)
            retryPolicy {
                maxAttempts(4)
                notCounting<IllegalStateException>()
                deadLetterAt<IllegalArgumentException>()
            }
        }
        assertThat(opts.ordering()).isEqualTo(Ordering.SINGULAR)
        assertThat(opts.concurrency()).isEqualTo(8)
        assertThat(opts.retryPolicy().maxAttempts()).isEqualTo(4)
        assertThat(opts.retryPolicy().classify(IllegalArgumentException("bad")))
            .isEqualTo(io.github.khopland.varde.RetryPolicy.FailureKind.DEAD_LETTER)
        assertThat(opts.retryPolicy().classify(IllegalStateException("transient")))
            .isEqualTo(io.github.khopland.varde.RetryPolicy.FailureKind.NOT_COUNTED)

        val policy = retryPolicy { maxAttempts(2) }
            .deadLetterAt<IllegalArgumentException>()
            .notCounting<IllegalStateException>()
        assertThat(policy.classify(IllegalArgumentException("bad")))
            .isEqualTo(io.github.khopland.varde.RetryPolicy.FailureKind.DEAD_LETTER)
        assertThat(policy.classify(IllegalStateException("wait")))
            .isEqualTo(io.github.khopland.varde.RetryPolicy.FailureKind.NOT_COUNTED)

        // Concrete topicRef matches Java TopicRef.of
        assertThat(topicRef<Order>("kt-orders")).isEqualTo(io.github.khopland.varde.TopicRef.of("kt-orders", Order::class.java))

        // DB-free TestTask helpers
        val unitTask = testTask(topicA, "u-1", "payload")
            .withContext("ctx-value")
        val decision = unitTask.runSuspend { task: Task<String> ->
            yield()
            assertThat(task.context<String>()).isEqualTo("ctx-value")
            assertThat(task.findContext<Int>()).isNull()
            Decision.success("ok:${task.requirePayload()}")
        }
        assertThat(decision).isEqualTo(Decision.success("ok:payload"))
    }

    @Test
    fun `task once supports Unit actions and nullable generic results`() {
        val onceTopic = topicRef<String>("kt-once-nullable-unit")
        val unitCalls = AtomicInteger()
        val nullCalls = AtomicInteger()
        val listCalls = AtomicInteger()
        val seen = CopyOnWriteArrayList<String>()

        varde(vardeExt.dataSource()) {
            schema("varde")
            migrateSchema(false)
            codecs(io.github.khopland.varde.jackson.JacksonPayloadCodecs(tools.jackson.databind.json.JsonMapper.builder().build()))
            topic(onceTopic, options = {
                retryPolicy { maxAttempts(3); initialDelay(Duration.ofMillis(10)); maxDelay(Duration.ofMillis(10)) }
            }) { task ->
                task.once<Unit>("notify") { unitCalls.incrementAndGet() }
                val missing = task.once<String?>("lookup-missing") {
                    nullCalls.incrementAndGet()
                    null
                }
                val tags = task.once<List<String>?>("load-tags") {
                    listCalls.incrementAndGet()
                    listOf("vip", "eu")
                }
                seen += "${task.failures()}:$missing:$tags"
                if (task.failures() == 0) {
                    Decision.retryAfter(Duration.ZERO, IllegalStateException("retry once"))
                } else {
                    Decision.success()
                }
            }
        }.use { engine ->
            engine.start()
            VardeTester.of(engine).use { tester ->
                engine.push(onceTopic, "k-1", "go")
                tester.drain(onceTopic)
            }
        }

        assertThat(unitCalls.get()).isEqualTo(1)
        assertThat(nullCalls.get()).isEqualTo(1)
        assertThat(listCalls.get()).isEqualTo(1)
        assertThat(seen).containsExactly("0:null:[vip, eu]", "1:null:[vip, eu]")
    }
}
