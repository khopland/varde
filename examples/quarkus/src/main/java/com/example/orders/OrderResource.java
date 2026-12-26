package com.example.orders;

import java.sql.SQLException;

import io.github.khopland.varde.workflow.RunHandle;
import io.github.khopland.varde.workflow.RunOutcome;
import io.github.khopland.varde.workflow.VardeWorkflows;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;

@Path("/orders")
public class OrderResource {

    private final OrderStore orders;
    private final VardeWorkflows workflows;

    OrderResource(OrderStore orders, VardeWorkflows workflows) {
        this.orders = orders;
        this.workflows = workflows;
    }

    @POST
    public void place(Order order) throws SQLException {
        orders.place(order);
    }

    @GET
    @Path("/{id}")
    public String status(String id) throws SQLException {
        return orders.status(id).orElseThrow(NotFoundException::new);
    }

    /** The customer sends the order back. */
    @POST
    @Path("/returns")
    public void takeBack(Order order) {
        workflows.start(Returns.Return.class, order.id(), order);
    }

    /** The parcel has come. */
    @POST
    @Path("/returns/{id}/parcel")
    public void received(String id, Returns.Received parcel) {
        run(id).signal(parcel);
    }

    /** What the customer gets back, or 404 until that is known. */
    @GET
    @Path("/returns/{id}")
    public Returns.Refund refund(String id) {
        if (run(id).outcome().orElse(null) instanceof RunOutcome.Completed<Returns.Refund>(Returns.Refund refund)) {
            return refund;
        }
        throw new NotFoundException();
    }

    private RunHandle<Returns.Refund> run(String id) {
        return workflows.run(Returns.Return.class, id).orElseThrow(NotFoundException::new);
    }
}
