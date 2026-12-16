package io.github.khopland.varde.kotlin

import io.github.khopland.varde.BatchHandler
import io.github.khopland.varde.Decision
import io.github.khopland.varde.TaskHandler
import io.github.khopland.varde.junit.TestTask
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

/**
 * The handler contract: returning normally is success, a returned [Decision] is honored, and a stray
 * value fails loudly instead of being silently mistaken for success.
 */
class HandlerDslTest {

    data class Order(val id: String)

    private val orders = topicRef<Order>("orders")

    @Suppress("UNCHECKED_CAST")
    private fun single(block: TaskScope<Order>.() -> Unit): TaskHandler<Order> =
        TaskDsl().apply { topic(orders, block = block) }.registrations.single().singleHandler() as TaskHandler<Order>

    @Suppress("UNCHECKED_CAST")
    private fun batch(block: TaskScope<Order>.() -> Unit): BatchHandler<Order> =
        TaskDsl().apply { topic(orders, block = block) }.registrations.single().batchHandler() as BatchHandler<Order>

    private fun task(identifier: String) = TestTask.of(orders, identifier, Order(identifier))

    @Test
    fun `returning normally is success`() {
        val handled = mutableListOf<Long>()

        val decision = single { handle { task -> handled += task.id } }.handle(task("o-1"))

        assertThat(decision).isSameAs(Decision.success())
        assertThat(handled).hasSize(1)
    }

    @Test
    fun `a returned decision is honored`() {
        val cause = IllegalStateException("down")

        assertThat(single { handle { Decision.retry(cause) } }.handle(task("o-1")))
            .isInstanceOf(Decision.Retry::class.java)
        assertThat(single { handle { Decision.filtered("not for us") } }.handle(task("o-1")))
            .isInstanceOf(Decision.Filtered::class.java)
    }

    @Test
    fun `a stray return value fails loudly instead of succeeding`() {
        assertThatThrownBy { single { handle { Order("oops") } }.handle(task("o-1")) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("orders")
            .hasMessageContaining("Order")
    }

    @Test
    fun `a batch that returns nothing succeeds for every task`() {
        val tasks = listOf(task("o-1"), task("o-2"))

        val decisions = batch { batch { } }.handle(tasks)

        assertThat(decisions).hasSize(2)
        assertThat(decisions.values).allMatch { it === Decision.success() }
    }

    @Test
    fun `a batch can decide per task`() {
        val tasks = listOf(task("o-1"), task("o-2"))

        val decisions = batch {
            batch { claimed -> claimed.decidedBy { t -> if (t.identifier() == "o-2") Decision.filtered("skip") else Decision.success() } }
        }.handle(tasks)

        assertThat(decisions).hasSize(2)
        assertThat(decisions.values.count { it is Decision.Filtered }).isEqualTo(1)
    }

    @Test
    fun `batch helpers cover all success and exceptions`() {
        val tasks = listOf(task("o-1"), task("o-2"))

        assertThat(tasks.allSucceeded().values).allMatch { it === Decision.success() }

        val except = tasks.succeededExcept { t ->
            if (t.identifier() == "o-2") Decision.deadLetter(IllegalStateException("bad")) else null
        }
        assertThat(except.values.count { it is Decision.DeadLetter }).isEqualTo(1)
    }

    @Test
    fun `a batch with a bad map key fails loudly`() {
        val decisions = mapOf("o-1" to Decision.success())

        assertThatThrownBy {
            batch { batch { decisions } }.handle(listOf(task("o-1")))
        }.isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("key")
    }
}
