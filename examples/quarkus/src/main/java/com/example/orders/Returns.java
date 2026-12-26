package com.example.orders;

import java.time.Duration;

import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.quarkus.VardeWorkflow;
import io.github.khopland.varde.workflow.AwaitTimeoutException;
import io.github.khopland.varde.workflow.Flow;
import io.github.khopland.varde.workflow.WorkflowSpec;

import io.quarkus.logging.Log;
import io.quarkus.runtime.annotations.RegisterForReflection;
import jakarta.enterprise.context.ApplicationScoped;

/** Takes an order back. That may take weeks, in which the application can stop and start. */
@ApplicationScoped
public class Returns {

    @VardeName("return")
    public interface Return extends WorkflowSpec<Order, Refund> {}

    /** The parcel is back. A native image can't see that the method below reads one from JSON, so it is told here. */
    @RegisterForReflection
    public record Received(boolean undamaged) {}

    public record Refund(int cents) {}

    @VardeWorkflow(spec = Return.class)
    Refund takeBack(Order order, Flow flow) {
        Received parcel;
        try {
            parcel = flow.await("parcel", Received.class, Duration.ofDays(30));
        } catch (AwaitTimeoutException _) {
            return new Refund(0);
        }
        int cents = parcel.undamaged() ? order.cents() : order.cents() / 2;
        return flow.step("refund", () -> {
            Log.infof("%d cents back to %s", cents, order.email());
            return new Refund(cents);
        });
    }
}
