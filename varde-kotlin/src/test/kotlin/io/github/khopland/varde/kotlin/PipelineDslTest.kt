package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.Ordering
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class PipelineDslTest {

    data class Order(val id: String)

    @Test
    fun `records a pipeline topic with steps and names`() {
        val dsl = TaskDsl().apply {
            topic<Order>("orders", topicOptions { ordering = Ordering.SINGULAR }) {
                pipeline {
                    step { _, _ -> Decision.success() }
                    step("charge") { _, _ -> Decision.success() }
                }
            }
        }

        val registration = dsl.registrations.single()
        assertThat(registration.ref().name()).isEqualTo("orders")
        assertThat(registration.options()!!.ordering()).isEqualTo(Ordering.SINGULAR)
        assertThat(registration.batchHandler()).isNotNull()
    }

    @Test
    fun `records a pipeline with a batch step`() {
        val dsl = TaskDsl().apply {
            topic<Order>("orders") {
                pipeline {
                    batch { tasks, _ -> tasks.associate { it.id() to Decision.success() } }
                }
            }
        }

        assertThat(dsl.registrations.single().batchHandler()).isNotNull()
    }

    @Test
    fun `records a pipeline with parallel branches`() {
        val dsl = TaskDsl().apply {
            topic<Order>("orders") {
                pipeline {
                    step { _, _ -> Decision.success() }
                    parallel {
                        branch { step("charge") { _, _ -> Decision.success() } }
                        branch { step("reserve") { _, _ -> Decision.success() } }
                    }
                }
            }
        }

        assertThat(dsl.registrations.single().batchHandler()).isNotNull()
    }

    @Test
    fun `pipeline and handle cannot be combined`() {
        assertThatThrownBy {
            TaskDsl().apply {
                topic<Order>("orders") {
                    handle { Decision.success() }
                    pipeline { step { _, _ -> Decision.success() } }
                }
            }
        }.isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("more than one handler")
    }

    @Test
    fun `a pipeline with no steps is rejected`() {
        assertThatThrownBy {
            TaskDsl().apply { topic<Order>("orders") { pipeline { } } }
        }.isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("at least one step")
    }
}
