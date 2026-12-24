package com.example.shop;

import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.workflow.WorkflowSpec;

/** What happens to an order, from the shop's till to the customer's door. {@link OrderFlowConfiguration} has the steps. */
@VardeName("order")
public interface OrderFlow extends WorkflowSpec<OrderFlow.Order, String> {

    record Order(String id, String product, String email, int cents) {}

    /** The signal that the warehouse sends. */
    record Packed(String parcel) {}
}
