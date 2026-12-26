package io.github.khopland.varde.quarkus.junit;

import java.util.List;
import java.util.stream.Stream;

import io.github.khopland.varde.junit.VardeTester;

import io.quarkus.arc.Arc;
import io.quarkus.arc.ArcContainer;
import io.quarkus.test.junit.callback.QuarkusTestAfterEachCallback;
import io.quarkus.test.junit.callback.QuarkusTestMethodContext;
import org.jetbrains.annotations.ApiStatus.Internal;

/** Resets Varde after each method of a {@link VardeTest}, once the test's own {@code @AfterEach} methods have run. */
@Internal
public final class VardeTestReset implements QuarkusTestAfterEachCallback {
    @Override
    public void afterEach(QuarkusTestMethodContext context) {
        List<Object> outer = context.getOuterInstances();
        boolean reset = Stream.concat(Stream.of(context.getTestInstance()), outer.reversed().stream())
            .map(instance -> instance.getClass().getAnnotation(VardeTest.class)).filter(found -> found != null).findFirst()
            .map(VardeTest::resetAfterEach).orElse(false);
        ArcContainer container = Arc.container(); // none if the application runs in a process of its own
        if (reset && container != null && container.isRunning()) {
            container.select(VardeTester.class).stream().findFirst().ifPresent(VardeTester::reset);
        }
    }
}
