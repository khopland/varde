package io.github.khopland.varde.kotlin

import io.github.khopland.varde.flow.VardeFlows
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class VardeDslRootTest {

    data class Order(val id: String)

    private val flows = VardeFlows.builder().build()

    @Test
    fun `several tasks blocks compose instead of overwriting`() {
        val root = VardeDslRoot().apply {
            tasks { topic<Order>("orders") { handle { } } }
            tasks { topic<Order>("other") { handle { } } }
        }

        assertThat(root.buildTasks(flows).registrations).hasSize(2)
    }

    @Test
    fun `a topic cannot be both a worker and producer-only across blocks`() {
        val orders = Topic<Order>("orders")

        val root = VardeDslRoot().apply {
            tasks { topic(orders) { handle { } } }
            tasks { producerTopic(orders) }
        }

        assertThatThrownBy { root.buildTasks(flows) }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("orders")
    }

    @Test
    fun `feeds and workflows compose across blocks`() {
        val root = VardeDslRoot().apply {
            workflows { workflow<Order, String>("first") { _, order -> order.id } }
            workflows { workflow<Order, String>("second") { _, order -> order.id } }
        }

        assertThat(root.workflowDsl.registrations).hasSize(2)
    }
}
