package io.github.khopland.varde.kotlin

import io.github.khopland.varde.junit.TestTask
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class VardeExtensionsTest {

    data class Order(val id: String)

    @Test
    fun `payload is a property and requirePayload unwraps it`() {
        val task = TestTask.of(topicRef<Order>("orders"), "order-1", Order("1"))

        assertThat(task.payload).isEqualTo(Order("1"))
        assertThat(task.requirePayload()).isEqualTo(Order("1"))
    }

    @Test
    fun `requirePayload fails with the task identity`() {
        val task = TestTask.of(topicRef<Order>("orders"), "order-1", null)

        assertThatThrownBy { task.requirePayload() }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("orders")
            .hasMessageContaining("order-1")
    }}
