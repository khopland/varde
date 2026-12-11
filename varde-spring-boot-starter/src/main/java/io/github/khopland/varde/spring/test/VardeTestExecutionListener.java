package io.github.khopland.varde.spring.test;

import io.github.khopland.varde.junit.VardeTester;

import org.springframework.context.ApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.TestContext;
import org.springframework.test.context.TestContextAnnotationUtils;
import org.springframework.test.context.support.AbstractTestExecutionListener;

/**
 * Calls {@link VardeTester#reset()} after each test method of a {@link VardeTest} class whose
 * {@link VardeTest#resetAfterEach()} is enabled.
 *
 * <p>Ordered before {@code TransactionalTestExecutionListener} (4000) so its after-method callback
 * runs after a test-managed transaction has rolled back and released its row locks, and before
 * {@code DirtiesContextTestExecutionListener} (3000) would close the context.
 */
public final class VardeTestExecutionListener extends AbstractTestExecutionListener {

    @Override
    public int getOrder() {
        return 3500;
    }

    @Override
    public void afterTestMethod(TestContext testContext) {
        VardeTest annotation = TestContextAnnotationUtils.findMergedAnnotation(testContext.getTestClass(), VardeTest.class);
        if (annotation == null || !annotation.resetAfterEach() || !testContext.hasApplicationContext()) {
            return;
        }
        ApplicationContext context = testContext.getApplicationContext();
        if (context instanceof ConfigurableApplicationContext configurable && !configurable.isActive()) {
            return;
        }
        context.getBeanProvider(VardeTester.class).ifAvailable(VardeTester::reset);
    }
}
