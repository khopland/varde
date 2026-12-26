package io.github.khopland.varde.quarkus.junit;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Inherited;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import io.github.khopland.varde.junit.VardeTester;

import io.quarkus.test.common.WithTestResource;
import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Makes a {@code @QuarkusTest} control Varde:
 *
 * <ul>
 *   <li>A {@link VardeTester} can be injected, to drain topics, move the clock and see what was pushed. With
 *       {@code varde-workflow} there is a {@code WorkflowTester} too.</li>
 *   <li>If the default data source has no URL, so there are no Dev Services either, it gets an embedded Postgres, which needs
 *       no Docker. Set {@code quarkus.datasource.devservices.enabled=false} for the tests to always have that.</li>
 *   <li>Nodes have a heartbeat of 200 ms and a lease of 2 s, unless the configuration says otherwise.</li>
 *   <li>{@link VardeTester#reset()} is called after each test method, so that the next one finds no tasks, runs or feed
 *       state.</li>
 * </ul>
 *
 * {@snippet :
 * @QuarkusTest
 * @VardeTest(processing = VardeTest.Processing.MANUAL)
 * class OrdersTest {
 *     @Inject Orders orders;
 *     @Inject VardeTester tester;
 *
 *     @Test
 *     void sendsAReceipt() {
 *         orders.place("o-1");
 *         tester.drain(ReceiptTopic.class);
 *         tester.assertSucceeded(ReceiptTopic.class, "o-1");
 *     }
 * }
 * }
 *
 * <p>Test classes with the same values share one application, and Quarkus starts it again for others.
 */
@Documented
@Experimental
@Inherited
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
@WithTestResource(VardeTestResource.class)
public @interface VardeTest {
    /** How tasks come to run. */
    Processing processing() default Processing.AUTO;

    /** Whether to call {@link VardeTester#reset()} after each test method. */
    boolean resetAfterEach() default true;

    /** Whether to start an embedded Postgres if the default data source has no URL. */
    boolean embeddedPostgres() default true;

    /** How tasks come to run. */
    @Experimental
    enum Processing {
        /** In the background, as in production. */
        AUTO,
        /** Only when the test says so, such as with {@link VardeTester#drain(Class)}. */
        MANUAL
    }
}
