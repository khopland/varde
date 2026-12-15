package io.github.khopland.varde.kotlin

/**
 * A name for Varde's workflow context that does not collide with [kotlinx.coroutines.flow.Flow]:
 *
 * ```
 * import io.github.khopland.varde.kotlin.VardeFlow
 *
 * workflow<Order, Receipt>("fulfil") { flow: VardeFlow, order -> ... }
 * ```
 */
typealias VardeFlow = io.github.khopland.varde.flow.Flow
