package io.github.khopland.varde.quarkus.junit;

import java.time.Duration;
import java.util.List;

import io.github.khopland.varde.Retention;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.VardeTestClock;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.quarkus.runtime.VardeModule;

import io.quarkus.arc.All;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jetbrains.annotations.ApiStatus.Internal;

/** Gives Varde a clock that can be moved, and makes the {@link VardeTester}. The Quarkus extension adds it in tests. */
@Internal
@Singleton
public final class TestBeans implements VardeModule {
    private final VardeTestClock clock = new VardeTestClock();
    private final Instance<VardeTester> tester;

    TestBeans(Instance<VardeTester> tester) {
        this.tester = tester;
    }

    @Override
    public void configure(Varde.Builder builder) {
        builder.clockOffsetSupplier(clock).defaultRetention(Retention.allOutcomes(Duration.ofDays(7)));
    }

    /** Before Varde starts, so that it runs no task on its own if the test wants none. */
    @Override
    public void register() {
        boolean manual = ConfigProvider.getConfig().getOptionalValue(VardeTestResource.PROCESSING, String.class)
            .filter(VardeTest.Processing.MANUAL.name()::equals).isPresent();
        tester.get().setManualProcessing(manual);
    }

    @Produces
    @Singleton
    VardeTestClock clock() {
        return clock;
    }

    @Produces
    @Singleton
    VardeTester tester(Varde varde, @All List<TestHook> hooks) {
        clock.attach(varde);
        VardeTester made = VardeTester.of(List.of(varde), delta -> {
            clock.advance(delta);
            hooks.forEach(TestHook::afterClockMove);
        }, clock::reset);
        hooks.forEach(hook -> made.addResetHook(hook::onReset));
        made.addResetHook(() -> {
            List<String> tables = hooks.stream().flatMap(hook -> hook.tablesToWipe().stream()).toList();
            if (!tables.isEmpty()) {
                made.wipeTables(tables);
            }
        });
        hooks.forEach(hook -> made.addAfterResetHook(hook::afterReset));
        return made;
    }

    static void close(@Disposes VardeTester made) {
        made.close();
    }
}
