package com.example.kotlinquickstart

import io.github.khopland.varde.kotlin.Topic

/** Typed handles: declared once, then shared by producers, workers and schedules. */
object Topics {

    data class OrderPlaced(val orderId: String, val customerEmail: String, val amountCents: Int)

    val ORDER_FULFILLMENT: Topic<OrderPlaced> = Topic("order-fulfillment")

    val ORDER_DIGEST: Topic<String> = Topic("order-digest")
}
