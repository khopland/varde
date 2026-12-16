package com.example.kotlinquickstart

import io.github.khopland.varde.Varde
import io.github.khopland.varde.kotlin.push
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/**
 * Producer service demonstrating transactional push: the domain write and the Varde enqueue share
 * the same Spring `@Transactional` Postgres connection, so a rollback drops the task too.
 */
@Service
class OrderService(private val jdbc: JdbcTemplate, private val varde: Varde) {

    @Transactional
    fun placeOrder(orderId: String, customerEmail: String, amountCents: Int, simulateRollback: Boolean = false) {
        jdbc.update(
            "INSERT INTO demo_orders (id, customer_email, amount_cents, status) VALUES (?, ?, ?, 'PENDING')",
            orderId,
            customerEmail,
            amountCents,
        )
        varde.push(
            Topics.ORDER_FULFILLMENT,
            orderId,
            Topics.OrderPlaced(orderId, customerEmail, amountCents),
        )
        if (simulateRollback) {
            throw IllegalStateException("Simulated business failure after push")
        }
    }
}
