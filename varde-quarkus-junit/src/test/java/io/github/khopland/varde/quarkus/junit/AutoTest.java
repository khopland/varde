package io.github.khopland.varde.quarkus.junit;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.locks.LockSupport;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.VardeEngine;

import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/** Tasks and feeds run on their own, and Varde is left as it is after each test. */
@QuarkusTest
@VardeTest(resetAfterEach = false)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class AutoTest {
    @Inject
    Shop shop;
    @Inject
    Varde varde;

    @Test
    @Order(1)
    void tasksAndFeedsRunByThemselves() {
        shop.order("auto");
        long end = System.nanoTime() + 10_000_000_000L;
        while (shop.receipts("auto") == 0 || !shop.seen().contains("number one")) {
            assertThat(System.nanoTime()).as("seen: %s", shop.seen()).isLessThan(end);
            LockSupport.parkNanos(5_000_000);
        }
    }

    @Test
    @Order(2)
    void nothingIsReset() {
        assertThat(varde.admin().searchByIdentifier("auto", 1)).hasSize(1);
        assertThat(((VardeEngine) varde).isRunning()).isTrue();
    }
}
