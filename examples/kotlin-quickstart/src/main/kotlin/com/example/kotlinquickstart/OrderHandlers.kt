package com.example.kotlinquickstart

import io.github.khopland.varde.Decision
import io.github.khopland.varde.Task
import io.github.khopland.varde.kotlin.requirePayload
import org.springframework.stereotype.Component
import java.sql.PreparedStatement

/**
 * Worker handler running on Java 25 virtual threads, holding no DB connection during business
 * logic and committing the domain write atomically with task completion via `task.onCommit(...)`.
 *
 * Returning normally would also mean success; returning a `Decision` keeps retry, dead-letter and
 * filter available.
 */
@Component
class OrderHandlers {

    fun handleOrderFulfillment(task: Task<Topics.OrderPlaced>): Decision {
        val order = task.requirePayload()
        // External/non-DB work goes here, then the status transition commits with the task:
        task.onCommit { connection ->
            connection.prepareStatement(
                "UPDATE demo_orders SET status = 'FULFILLED' WHERE id = ?",
            ).use { statement: PreparedStatement ->
                statement.setString(1, order.orderId)
                statement.executeUpdate()
            }
        }
        return Decision.success()
    }
}
