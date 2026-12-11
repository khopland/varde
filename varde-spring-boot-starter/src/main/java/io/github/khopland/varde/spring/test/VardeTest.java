package io.github.khopland.varde.spring.test;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Inherited;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import io.github.khopland.varde.junit.VardeTester;

import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.test.context.ContextCustomizerFactories;
import org.springframework.test.context.TestExecutionListeners;

/**
 * Turns a {@code @SpringBootTest} into a Varde test:
 *
 * <ul>
 *   <li>wires a movable simulated DB clock into the auto-configured {@code Varde} (and
 *       {@code VardeScheduler} when {@code varde-recurring} is present);</li>
 *   <li>exposes a {@link VardeTester} bean bound to that engine and clock, so tests can
 *       {@code drain}, {@code drainOnly}, {@code claimOnly}, {@code deliverTwice},
 *       {@code assertPushed} and {@code advanceClock} instead of polling;</li>
 *   <li>provides an embedded Postgres {@code DataSource} when the test has none of its own
 *       (no {@code DataSource} bean, no {@code JdbcConnectionDetails} such as a Testcontainers
 *       {@code @ServiceConnection}, and no {@code spring.datasource.url});</li>
 *   <li>applies fast test defaults ({@code varde.manage-partitions=false}, 200 ms heartbeat,
 *       2 s node lease), which {@code @SpringBootTest(properties = ...)} can still override;</li>
 *   <li>optionally holds all background processing ({@code processing = MANUAL}) so tasks only
 *       run when the test drains a topic;</li>
 *   <li>calls {@link VardeTester#reset()} after every test method, so test methods (and test
 *       classes sharing the same configuration) reuse one cached context without
 *       {@code @DirtiesContext}.</li>
 * </ul>
 *
 * <p>Requires {@code varde-junit} on the test classpath next to {@code varde-spring-boot-starter}.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Inherited
@ImportAutoConfiguration({VardeTestEmbeddedPostgresAutoConfiguration.class, VardeTestAutoConfiguration.class})
@ContextCustomizerFactories(VardeTestContextCustomizerFactory.class)
@TestExecutionListeners(listeners = VardeTestExecutionListener.class,
    mergeMode = TestExecutionListeners.MergeMode.MERGE_WITH_DEFAULTS)
public @interface VardeTest {

    /**
     * Whether to provide an embedded Postgres {@code DataSource} (a database cloned from a
     * pre-migrated template) when the test does not configure one itself. Default {@code true}.
     */
    boolean embeddedPostgres() default true;

    /** Whether to call {@link VardeTester#reset()} after each test method. Default {@code true}. */
    boolean resetAfterEach() default true;

    /**
     * How workers pick up tasks. {@link Processing#AUTO} (default) runs them in the background as in
     * production; {@link Processing#MANUAL} only runs them inside {@code VardeTester.drain},
     * {@code drainOnly} or a {@code claimOnly} hold (see {@link VardeTester#setManualProcessing(boolean)}).
     */
    Processing processing() default Processing.AUTO;

    /** Worker processing mode for {@link VardeTest#processing()}. */
    enum Processing {
        /** Workers claim tasks in the background, as in production. */
        AUTO,
        /** Workers only claim tasks while the test drains a topic, so intermediate state never races. */
        MANUAL
    }
}
