package io.github.khopland.varde.kotlin

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class WorkflowDslTest {

    data class Request(val id: String)
    data class Receipt(val id: String)

    @Test
    fun `records a workflow by name`() {
        val dsl = WorkflowDsl().apply {
            workflow<Request, Receipt>("order-fulfillment") { _, request -> Receipt(request.id) }
        }

        assertThat(dsl.registrations).hasSize(1)
        assertThat(dsl.registrations.single().ref().name()).isEqualTo("order-fulfillment")
    }

    @Test
    fun `records a workflow by reference`() {
        val ref = workflowRef<Request, Receipt>("order-fulfillment")

        val dsl = WorkflowDsl().apply {
            workflow(ref) { _, request -> Receipt(request.id) }
        }

        assertThat(dsl.registrations.single().ref()).isEqualTo(ref)
    }

    @Test
    fun `records a workflow with options`() {
        val dsl = WorkflowDsl().apply {
            workflow<Request, Receipt>(
                "order-fulfillment",
                workflowOptions {
                    concurrency = 3
                    version = 7
                },
            ) { _, request -> Receipt(request.id) }
        }

        val options = dsl.registrations.single().options()
        assertThat(options.concurrency()).isEqualTo(3)
        assertThat(options.version()).isEqualTo(7)
    }

    @Test
    fun `records a workflow without a result`() {
        val dsl = WorkflowDsl().apply {
            workflow<Request>("cleanup") { _, _ -> }
        }

        assertThat(dsl.registrations.single().ref().name()).isEqualTo("cleanup")
        assertThat(dsl.registrations.single().ref().outputType().type()).isEqualTo(Void::class.java)
    }

    @Test
    fun `duplicate workflow names are rejected early`() {
        assertThatThrownBy {
            WorkflowDsl().apply {
                workflow<Request, Receipt>("order-fulfillment") { _, request -> Receipt(request.id) }
                workflow<Request, Receipt>("order-fulfillment") { _, request -> Receipt(request.id) }
            }
        }.isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("order-fulfillment")
    }
}
