package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.TaskDraft
import io.github.khopland.varde.Varde
import io.github.khopland.varde.feed.test.MemoryFeed
import io.github.khopland.varde.flow.FlowTester
import io.github.khopland.varde.flow.RunOutcome
import io.github.khopland.varde.junit.EmbeddedVardePostgres
import io.github.khopland.varde.junit.VardeTestClock
import io.github.khopland.varde.junit.VardeTester
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger

/**
 * End-to-end proof that the standalone `varde(dataSource) { }` block is a complete runtime: typed
 * payloads survive the database round trip with Kotlin data-class semantics, feeds create typed
 * tasks, pipelines run steps, workflow steps are journaled, and a payload-free topic uses the void
 * codec.
 */
class StandaloneE2eTest {

    data class Order(val id: String, val total: Int, val coupon: String? = null)

    data class Receipt(val orderId: String, val total: Int)

    data class Release(val id: String, val title: String)

    private val orders = CopyOnWriteArrayList<Order>()
    private val releases = CopyOnWriteArrayList<Release>()
    private val noteHandlerCalls = AtomicInteger()
    private val source = MemoryFeed.of<Release>()

    private lateinit var db: EmbeddedVardePostgres.TestDatabase
    private lateinit var app: VardeApplication
    private lateinit var tester: VardeTester
    private val clock = VardeTestClock()

    @BeforeEach
    fun start() {
        db = EmbeddedVardePostgres.createDatabase()
        app = vardeApplication(db.dataSource()) {
            configure {
                migrateSchema(false)
                managePartitions(false)
                clockOffsetSupplier(clock)
                heartbeatInterval(200.milliseconds)
                nodeLease(2.seconds)
            }
            tasks {
                topic<Order>(ORDERS.name()) {
                    handle { task ->
                        orders += task.requirePayload()
                        Decision.success()
                    }
                }
                topic<Release>(RELEASED.name()) {
                    pipeline {
                        step("record") { task, _ ->
                            releases += task.requirePayload()
                            Decision.success()
                        }
                        step("check-title") { task, _ ->
                            check(task.requirePayload().title.isNotBlank())
                            Decision.success()
                        }
                    }
                }
                topic<Unit>(NOTES.name()) {
                    handle {
                        noteHandlerCalls.incrementAndGet()
                        Decision.success()
                    }
                }
            }
            feeds {
                feed("releases", source) { to(RELEASED, Release::id) }
            }
            workflows {
                workflow<Order, Receipt>(FULFIL.name()) { flow, order ->
                    flow.step("charge") { Receipt(order.id, order.total) }
                }
            }
        }
        tester = VardeTester.of(listOf(app.engine), clock::advance, clock::reset)
        tester.setManualProcessing(true)
        clock.attach(app.engine)
        app.start()
    }

    @AfterEach
    fun stop() {
        app.close()
        db.close()
    }

    @Test
    fun `a typed push survives the database round trip`() {
        app.push(ORDERS, "order-1", Order("order-1", 2500)) {
            dedupKey("order-1")
            delay(30.seconds)
        }

        tester.drain(ORDERS)

        assertThat(orders).containsExactly(Order("order-1", 2500))
    }

    @Test
    fun `a payload-free topic pushes without a codec`() {
        app.push(NOTES, "note-1", null)

        tester.drain(NOTES)

        assertThat(noteHandlerCalls.get()).isEqualTo(1)
    }

    @Test
    fun `a feed routes entries into a typed pipeline topic`() {
        source.append(Release("r-1", "first release"))

        app.feeds.pollNow("releases", "0")
        pollReady(app.feeds.feeds().single().topic())
        tester.drainOnly(RELEASED)

        assertThat(releases).containsExactly(Release("r-1", "first release"))
    }

    /** Claims one feed poll and runs it once; a feed re-arms its own poll, so it is never drained dry. */
    private fun pollReady(topic: io.github.khopland.varde.TopicRef<*>) {
        tester.claimOnly(topic).use { tester.awaitIdle() }
    }

    @Test
    fun `a workflow runs and journals a typed step`() {
        val flowTester = FlowTester.of(app.flows, tester)

        val run = flowTester.start(FULFIL, "order-1", Order("order-1", 1200))
        val outcome = flowTester.runToEnd(run)

        assertThat(outcome).isInstanceOf(RunOutcome.Completed::class.java)
        assertThat((outcome as RunOutcome.Completed<Receipt>).output()).isEqualTo(Receipt("order-1", 1200))
    }

    @Test
    fun `the application delegating interface pushes like a Varde`() {
        val engine: Varde = app

        engine.push(TaskDraft.of(ORDERS, "order-2", Order("order-2", 99)))
        tester.drain(ORDERS)

        assertThat(orders).containsExactly(Order("order-2", 99))
    }

    private companion object {
        val ORDERS = topicRef<Order>("orders")
        val RELEASED = topicRef<Release>("released")
        val NOTES = topicRef<Unit>("notes")
        val FULFIL = workflowRef<Order, Receipt>("fulfil")
    }
}
