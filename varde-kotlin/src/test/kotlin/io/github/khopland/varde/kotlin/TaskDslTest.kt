package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.Ordering
import io.github.khopland.varde.flow.VardeFlows
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class TaskDslTest {

    data class Order(val id: String)

    @Test
    fun `records a single-handler topic with options`() {
        val dsl = TaskDsl().apply {
            topic<Order>(
                "orders",
                topicOptions {
                    ordering = Ordering.SINGULAR
                    concurrency = 4
                },
            ) {
                handle { Decision.success() }
            }
        }

        assertThat(dsl.registrations).hasSize(1)
        val registration = dsl.registrations.single()
        assertThat(registration.ref().name()).isEqualTo("orders")
        assertThat(registration.options()!!.ordering()).isEqualTo(Ordering.SINGULAR)
        assertThat(registration.options()!!.concurrency()).isEqualTo(4)
        assertThat(registration.hasWorker()).isTrue()
        assertThat(registration.singleHandler()).isNotNull()
    }

    @Test
    fun `records a batch handler`() {
        val dsl = TaskDsl().apply {
            topic<Order>("orders") {
                batch { tasks -> tasks.associate { it.id() to Decision.success() } }
            }
        }

        assertThat(dsl.registrations.single().batchHandler()).isNotNull()
    }

    @Test
    fun `records a producer-only topic`() {
        val dsl = TaskDsl().apply {
            producerTopic(topicRef<Order>("orders"))
        }

        val registration = dsl.registrations.single()
        assertThat(registration.hasWorker()).isFalse()
        assertThat(registration.ownsSettings()).isFalse()
    }

    @Test
    fun `duplicate topic names are rejected early`() {
        assertThatThrownBy {
            TaskDsl().apply {
                topic<Order>("orders") { handle { Decision.success() } }
                topic<Order>("orders") { handle { Decision.success() } }
            }
        }.isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("orders")
    }

    @Test
    fun `handle and batch cannot be combined`() {
        assertThatThrownBy {
            TaskDsl().apply {
                topic<Order>("orders") {
                    handle { Decision.success() }
                    batch { tasks -> tasks.associate { it.id() to Decision.success() } }
                }
            }
        }.isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("more than one handler")
    }

    @Test
    fun `a topic with no handler is rejected`() {
        assertThatThrownBy {
            TaskDsl().apply { topic<Order>("orders") { } }
        }.isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("no handler")
    }

    @Test
    fun `checkpointed needs a flows instance`() {
        assertThatThrownBy {
            TaskDsl().apply {
                topic<Order>("orders") { checkpointed { _, _ -> Decision.success() } }
            }
        }.isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("VardeFlows")
    }

    @Test
    fun `checkpointed wraps a flows handler`() {
        val flows = VardeFlows.builder().build()

        val dsl = TaskDsl(flows).apply {
            topic<Order>("orders") { checkpointed { _, _ -> Decision.success() } }
        }

        assertThat(dsl.registrations.single().singleHandler()).isNotNull()
    }
}
