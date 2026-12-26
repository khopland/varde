package io.github.khopland.varde.quarkus.runtime;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.recurring.CronExpression;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.SchedulerObserver;
import io.github.khopland.varde.recurring.VardeScheduler;

import io.quarkus.arc.All;
import io.quarkus.arc.Unremovable;
import jakarta.annotation.Priority;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.Reserve;
import jakarta.inject.Singleton;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.json.JsonMapper;

/** Runs the {@link RecurringSchedule} beans and the {@code @VardeScheduled} methods. */
@Singleton
public final class RecurringModule implements VardeModule {
    private final VardeConfig config;
    private final Schedules methods;
    private final List<RecurringSchedule<?>> beans;
    private final Instance<VardeScheduler> made;
    private @Nullable VardeScheduler scheduler;

    RecurringModule(VardeConfig config, Schedules methods, @All List<RecurringSchedule<?>> beans, Instance<VardeScheduler> made) {
        this.config = config;
        this.methods = methods;
        this.beans = beans;
        this.made = made;
    }

    /** Makes the scheduler. */
    @Singleton
    public static final class Producer {
        @Produces
        @Singleton
        @Reserve
        @Priority(0)
        @Unremovable
        VardeScheduler scheduler(VardeDatabase database, Varde varde, JsonMapper mapper, @All List<PayloadCodecs> codecs,
                                 @All List<SchedulerObserver> beans, @All List<ObserverSource<SchedulerObserver>> more) {
            List<SchedulerObserver> observers = new ArrayList<>(beans);
            more.forEach(source -> source.addTo(observers));
            return new VardeScheduler(database.own(), varde,
                PayloadCodecs.chain(Stream.concat(codecs.stream(), Stream.of(new JacksonPayloadCodecs(mapper))).toList()),
                varde instanceof VardeEngine engine ? engine::clockOffset : () -> Duration.ZERO,
                SchedulerObserver.composite(observers));
        }
    }

    @Override
    public void start(Varde varde) {
        Map<String, RecurringSchedule<?>> all = new LinkedHashMap<>();
        beans.forEach(schedule -> add(all, schedule));
        methods.found().forEach(method -> add(all, schedule(method)));
        VardeScheduler started = made.get();
        scheduler = started;
        started.start();
        all.values().forEach(started::register);
        if (config.recurring().pruneUnregistered()) {
            started.pruneExcept(all.keySet());
        }
    }

    @Override
    public void stop() {
        if (scheduler != null) {
            scheduler.close();
        }
    }

    private static void add(Map<String, RecurringSchedule<?>> all, RecurringSchedule<?> schedule) {
        if (all.putIfAbsent(schedule.name(), schedule) != null) {
            throw new VardeSetupException("Two schedules have the name " + schedule.name() + ", so only one of them would run.",
                "Give each RecurringSchedule bean and each @VardeScheduled method a name of its own.");
        }
    }

    private static RecurringSchedule<Void> schedule(TaskMethods.Schedule method) {
        try {
            return new RecurringSchedule<>(method.name(), method.topic(), TypeRef.of(Void.class), method.name(), null, Map.of(),
                method.cron() == null ? null : CronExpression.parse(method.cron()), method.interval(), method.zone());
        } catch (IllegalArgumentException e) {
            throw method.method().error("VRD-E304", "has a schedule that can't be used: " + e.getMessage(),
                "Write a cron expression such as 0 7 * * 1-5, or a fixedRate of 1ms or more.",
                "docs/tasks.md#recurring-schedules-varde-recurring", e);
        }
    }
}
