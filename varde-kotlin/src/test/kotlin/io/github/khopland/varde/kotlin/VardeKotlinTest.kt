package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.KeyTopicSpec
import io.github.khopland.varde.Task
import io.github.khopland.varde.TopicSpec
import io.github.khopland.varde.VardeName
import io.github.khopland.varde.junit.TestTask
import io.github.khopland.varde.junit.VardeAssertions
import io.github.khopland.varde.junit.VardeExtension
import io.github.khopland.varde.workflow.Workflow
import io.github.khopland.varde.workflow.WorkflowAssertions
import io.github.khopland.varde.workflow.WorkflowSpec
import java.util.concurrent.CopyOnWriteArrayList
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.RegisterExtension

class VardeKotlinTest {

    @VardeName("kt-orders")
    interface Orders : TopicSpec<String>

    @VardeName("kt-recalculate")
    interface Recalculate : KeyTopicSpec

    @VardeName("kt-invoices")
    interface Invoices : TopicSpec<String>

    @VardeName("kt-receipts")
    interface Receipts : TopicSpec<String>

    @VardeName("kt-greeting")
    interface Greeting : WorkflowSpec<String, String>

    /** Named after its class, as a handler written in Java would be: `ship-order`. */
    class ShipOrderHandler(private val shipped: MutableList<String>) : SuspendTopicHandler<String>() {
        override suspend fun handleSuspending(task: Task<String>): Decision {
            val doubled = withContext(Dispatchers.Default) { task.payload()!!.repeat(2) }
            shipped += "${task.identifier()}=$doubled"
            return Decision.success()
        }
    }

    private val orders = CopyOnWriteArrayList<String>()
    private val recalculated = CopyOnWriteArrayList<String>()
    private val invoiced = CopyOnWriteArrayList<String>()
    private val receipts = CopyOnWriteArrayList<String>()
    private val shipped = CopyOnWriteArrayList<String>()
    private val onVirtualThreads = CopyOnWriteArrayList<Boolean>()

    @JvmField
    @RegisterExtension
    val ext: VardeExtension = VardeExtension.create().manualProcessing().configure { builder ->
        builder.handler(suspendHandler(Orders::class, { concurrency(2) }) { task ->
            onVirtualThreads += Thread.currentThread().isVirtual
            val parts = listOf(async { task.identifier() }, async { task.payload() }).map { it.await() }
            orders += parts.joinToString("=")
            Decision.success()
        })
        builder.handler(topicHandler(Recalculate::class) { task ->
            recalculated += task.identifier()
            Decision.success()
        })
        builder.handler(pipeline(Invoices::class) {
            configure { batchSize(10) }
            skipIf("paid") { task, _ -> task.payload() == "paid" }
            suspendStep("charge", concurrency = 4) { task, _ ->
                invoiced += task.identifier()
                Decision.success()
            }
            each("receipt") { task, _ -> task.push<Receipts>(task.identifier(), "receipt for ${task.payload()}") }
        })
        builder.handler(topicHandler(Receipts::class) { task ->
            receipts += task.payload()!!
            Decision.success()
        })
        builder.handler(ShipOrderHandler(shipped))
    }

    @Test
    fun `a reified push reaches a suspend handler on a virtual thread`() {
        ext.varde().push<Orders>("o-1", "book")
        ext.varde().push(Orders::class, "o-2", "pen")
        ext.tester().drain(Orders::class.java)

        assertThat(orders).containsExactlyInAnyOrder("o-1=book", "o-2=pen")
        assertThat(onVirtualThreads).containsOnly(true)
    }

    @Test
    fun `a reified push checks the type of the payload`() {
        assertThatThrownBy { ext.varde().push<Orders>("o-3", 42) }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("Orders takes payloads of type java.lang.String, not java.lang.Integer")
    }

    @Test
    fun `a key-only topic takes a push without payload`() {
        ext.varde().push<Recalculate>("customer-7")
        ext.tester().drain(Recalculate::class.java)

        assertThat(recalculated).containsExactly("customer-7")
    }

    @Test
    fun `a pipeline runs its steps in order and pushes from a task`() {
        ext.varde().push<Invoices>("i-1", "open")
        ext.varde().push<Invoices>("i-2", "paid")
        ext.tester().drain(Invoices::class.java)
        ext.tester().drain(Receipts::class.java)

        assertThat(invoiced).containsExactly("i-1")
        VardeAssertions.assertThat(ext)
            .topic<Invoices>()
                .task("i-1").succeeded().andPushed<Receipts>("i-1").andTopic()
                .task("i-2").filtered()
        assertThat(receipts).containsExactly("receipt for open")
    }

    @Test
    fun `a step has the type that it names`() {
        val task = TestTask.of("o-1", "x").withOnce("lines", listOf(1, 2))
        assertThat(task.onceOf<List<Int>>("lines") { error("ran already") }).containsExactly(1, 2)
        assertThat(task.onceOf<String?>("nothing") { null }).isNull()
        val charged = runBlocking { task.suspendOnce<String>("charge") { withContext(Dispatchers.Default) { "pay-1" } } }
        assertThat(charged).isEqualTo("pay-1")
        assertThat(task.onceResults()).containsOnlyKeys("lines", "nothing", "charge")
    }

    @Test
    fun `a suspend handler class is named after the class`() {
        ext.varde().push(ShipOrderHandler::class, "s-1", "ab")
        ext.tester().drain("ship-order")

        assertThat(shipped).containsExactly("s-1=abab")
    }

    @Test
    fun `a workflow built in Kotlin runs its steps`() {
        val greeting = workflow(Greeting::class) {
            configure { batchSize(5) }
            suspendStep<String>("greet") { run, _ -> "hello ${run.input()}" }
            doStep("log") { _, _ -> }
            returns { run, ctx -> ctx.require(run, String::class.java).uppercase() }
        }

        WorkflowAssertions.assertThat(Workflow.runner(greeting).run("k-1", "ada"))
            .completedWith("HELLO ADA")
    }

    @Test
    fun `a plain method takes the types of its steps from the type arguments`() {
        val greeting = Workflow.forSpec(Greeting::class.java).method { input, flow ->
            val names = flow.stepOf<Map<String, List<String>>>("names") { mapOf("all" to listOf(input, "bo")) }
            val greetings = flow.mapParallel("name", names.getValue("all"), 1) { branch, name -> branch.stepOf<String>("greet") { "hi $name" } }
            flow.race("first", { greetings.joinToString() }, { branch -> branch.await("never", Greeting::class.java).toString() })
        }

        WorkflowAssertions.assertThat(Workflow.runner(greeting).run("k-3", "ada")).completedWith("hi ada, hi bo")
    }

    @Test
    fun `a step after returns fails instead of being left out`() {
        assertThatThrownBy {
            workflow(Greeting::class) {
                returns { run, _ -> run.input() }
                doStep("lost") { _, _ -> }
            }
        }.isInstanceOf(IllegalStateException::class.java).hasMessageContaining("returns")
    }

    @Test
    fun `reified AssertJ extensions assert on topics, tasks, and workflow outcomes`() {
        ext.varde().push<Invoices>("i-10", "open")
        ext.varde().push<Invoices>("i-11", "paid")
        ext.tester().drain(Invoices::class.java)
        ext.tester().drain(Receipts::class.java)

        VardeAssertions.assertThat(ext)
            .topic<Invoices>()
                .wasPushed(2)
                .task("i-10").succeeded().andPushed<Receipts>("i-10").andTopic()
                .task("i-11").filtered()
            .and()
            .hasNoDeadLetters()

        val greeting = workflow(Greeting::class) {
            suspendStep<String>("greet") { run, _ -> "hello ${run.input()}" }
            returns { run, ctx -> ctx.require(run, String::class.java).uppercase() }
        }
        WorkflowAssertions.assertThat(Workflow.runner(greeting).run("k-2", "ada"))
            .completedWith("HELLO ADA")
    }
}
