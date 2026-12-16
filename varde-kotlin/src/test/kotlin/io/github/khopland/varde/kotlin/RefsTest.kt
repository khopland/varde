package io.github.khopland.varde.kotlin

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

class RefsTest {

    @Test
    fun `captures a generic payload type`() {
        val ref = topicRef<List<String>>("orders")

        assertThat(ref.name()).isEqualTo("orders")
        assertThat(ref.payloadType().type().typeName).contains("List")
    }

    @Test
    fun `captures workflow input and output types`() {
        val ref = workflowRef<String, Int>("order-fulfillment")

        assertThat(ref.name()).isEqualTo("order-fulfillment")
        assertThat(ref.inputType().type().typeName).contains("String")
    }

    @Test
    fun `signal ref keeps its payload type`() {
        val ref = signalRef<String>("approval")

        assertThat(ref.name()).isEqualTo("approval")
        assertThat(ref.payloadType().type().typeName).contains("String")
    }

    @Test
    fun `a Topic handle is the same typed ref with a property name`() {
        val orders: Topic<String> = Topic("orders")

        assertThat(orders.name).isEqualTo("orders")
        assertThat(orders.name()).isEqualTo("orders")
        assertThat(orders.payloadType.type().typeName).contains("String")
    }

    @Test
    fun `a declaration returns the handle that was registered`() {
        val orders = Topic<String>("orders")

        val returned = TaskDsl().apply { topic(orders) { handle { } } }.registrations.single().ref()

        assertThat(returned).isSameAs(orders)
    }
}
