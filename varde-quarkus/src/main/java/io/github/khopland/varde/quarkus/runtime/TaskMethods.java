package io.github.khopland.varde.quarkus.runtime;

import java.lang.reflect.Method;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.quarkus.VardeScheduled;
import io.github.khopland.varde.quarkus.VardeTask;

import jakarta.enterprise.invoke.Invoker;
import org.jspecify.annotations.Nullable;

/** The {@link VardeTask} and {@link VardeScheduled} methods of the application. */
public final class TaskMethods {
    private static final String TASK_DOC = "docs/tasks.md#handlers";
    private static final String SCHEDULE_DOC = "docs/tasks.md#recurring-schedules-varde-recurring";

    /**
     * A {@link VardeTask} method as the build found it.
     *
     * @param spec the class of the {@code TopicSpec}, or empty
     * @param name the name in the annotation or in {@code @VardeName}, or empty
     */
    public record FoundTask(HandlerMethod method, String spec, String name, Options options) {}

    /** The options of a {@link VardeTask}, where empty and -1 are for what is not set. */
    public record Options(String ordering, String laneBlocking, int concurrency, int clusterConcurrency, int batchSize,
                          int maxConcurrencyPerKey, int maxAttempts, String replaceable, String executionTimeout, int settingsVersion) {}

    /** A {@link VardeScheduled} method as the build found it. */
    public record FoundSchedule(HandlerMethod method, String name, String cron, String fixedRate, String zone) {}

    /** A schedule, without the types of {@code varde-recurring}. */
    record Schedule(HandlerMethod method, String name, String topic, @Nullable String cron, @Nullable Duration interval, ZoneId zone) {}

    private record TaskMethod(HandlerMethod method, @Nullable String topic, String name, TypeRef<?> payload, Options options,
                              Call call) {}

    private record ScheduledMethod(FoundSchedule found, Call call) {}

    /** Passes the task where {@code isTask} is true and the payload elsewhere. */
    private record Call(Invoker<Object, @Nullable Object> invoker, List<Boolean> isTask) {
        Decision run(Task<?> task) throws Exception {
            @Nullable Object[] arguments = new Object[isTask.size()];
            for (int i = 0; i < arguments.length; i++) {
                arguments[i] = isTask.get(i) ? task : task.payload();
            }
            return invoker.invoke(null, arguments) instanceof Decision decision ? decision : Decision.success();
        }
    }

    private final List<TaskMethod> tasks;
    private final List<ScheduledMethod> scheduled;

    private TaskMethods(List<TaskMethod> tasks, List<ScheduledMethod> scheduled) {
        this.tasks = tasks;
        this.scheduled = scheduled;
    }

    /** Works out all that needs reflection, which in a native image is done while the image is built. */
    public static TaskMethods create(List<FoundTask> tasks, List<FoundSchedule> scheduled) {
        return new TaskMethods(tasks.stream().map(TaskMethods::task).toList(),
            scheduled.stream().map(found -> new ScheduledMethod(found, call(found.method()))).toList());
    }

    private static Call call(HandlerMethod method) {
        return new Call(method.newInvoker(), method.parameters().stream().map(Task.class.getName()::equals).toList());
    }

    private static TaskMethod task(FoundTask found) {
        HandlerMethod method = found.method();
        Options options = found.options();
        TopicOptions.Builder probe = TopicOptions.builder();
        try {
            configure(options, null, probe);
            if (!options.ordering().isEmpty()) {
                probe.build(); // else quarkus.varde.defaults.ordering may be what the options need
            }
        } catch (IllegalArgumentException e) {
            throw method.error("VRD-E304", "has an invalid @VardeTask option: " + e.getMessage(),
                "Check the attributes of @VardeTask.", TASK_DOC, e);
        }
        Call call = call(method);
        if (found.spec().isEmpty()) {
            return new TaskMethod(method, null, found.name(), inferPayload(method), options, call);
        }
        SpecResolver.TopicDescriptor<?> topic;
        try {
            topic = SpecResolver.resolveTopicRaw(method.load(found.spec()));
        } catch (IllegalArgumentException e) {
            throw method.error("VRD-E303", "has a @VardeTask with a TopicSpec that can't be used: " + e.getMessage(),
                "Pass an interface that extends TopicSpec<Payload>.", TASK_DOC, e);
        }
        Class<?> payload = HandlerMethod.raw(topic.payloadType().type());
        for (Class<?> parameter : method.reflect().getParameterTypes()) {
            if (parameter != Task.class && payload != null
                && !(HandlerMethod.boxed(parameter) instanceof Class<?> boxed && boxed.isAssignableFrom(payload))) {
                throw method.error("takes a " + parameter.getSimpleName() + ", but the payload of "
                    + topic.name() + " is a " + payload.getSimpleName(), "Take a " + payload.getSimpleName() + ".");
            }
        }
        return new TaskMethod(method, topic.name(), "", topic.payloadType(), options, call);
    }

    /** The type of the payload, or of the {@code Task}'s. */
    private static TypeRef<?> inferPayload(HandlerMethod method) {
        Method reflected = method.reflect();
        Type payload = null;
        Type ofTask = null;
        for (Type type : reflected.getGenericParameterTypes()) {
            if (type instanceof ParameterizedType p && p.getRawType() == Task.class) {
                ofTask = p.getActualTypeArguments()[0];
            } else if (type != Task.class) {
                payload = HandlerMethod.boxed(type);
            }
        }
        if (payload == null) {
            return ofTask == null || HandlerMethod.isOpen(ofTask) ? TypeRef.of(Void.class) : TypeRef.ofType(ofTask);
        }
        if (HandlerMethod.isOpen(payload)) {
            throw method.error("takes a " + payload + ", so the type of the payload isn't known", "Declare the type, or pass a TopicSpec.");
        }
        Class<?> own = HandlerMethod.raw(payload);
        Class<?> other = ofTask == null ? null : HandlerMethod.raw(ofTask);
        if (own != null && other != null && other != Object.class && !own.isAssignableFrom(other)) {
            throw method.error("takes a Task<" + other.getSimpleName() + "> and a " + own.getSimpleName(),
                "Use the same payload type for both.");
        }
        return TypeRef.ofType(payload);
    }

    private static void configure(Options from, @Nullable Duration executionTimeout, TopicOptions.Builder to) {
        if (!from.ordering().isEmpty()) {
            to.ordering(Ordering.valueOf(from.ordering()));
        }
        if (!from.laneBlocking().isEmpty()) {
            to.laneBlocking(LaneBlocking.valueOf(from.laneBlocking()));
        }
        if (from.concurrency() != -1) {
            to.concurrency(from.concurrency());
        }
        if (from.clusterConcurrency() != -1) {
            to.clusterConcurrency(from.clusterConcurrency());
        }
        if (from.batchSize() != -1) {
            to.batchSize(from.batchSize());
        }
        if (from.maxConcurrencyPerKey() != -1) {
            to.maxConcurrencyPerKey(from.maxConcurrencyPerKey());
        }
        if (from.maxAttempts() != -1) {
            to.retryPolicy(RetryPolicy.standard().attempts(from.maxAttempts()));
        }
        if (!from.replaceable().isEmpty()) {
            to.replaceable(Boolean.parseBoolean(from.replaceable()));
        }
        if (executionTimeout != null) {
            to.executionTimeout(executionTimeout);
        }
        if (from.settingsVersion() != -1) {
            to.settingsVersion(from.settingsVersion());
        }
    }

    /** Registers the methods, and returns the schedules that need a scheduler. */
    List<Schedule> registerOn(Varde varde) {
        tasks.forEach(method -> varde.registerInternal(topic(method)));
        List<Schedule> schedules = new ArrayList<>();
        Map<String, HandlerMethod> names = new HashMap<>();
        for (ScheduledMethod method : scheduled) {
            Schedule schedule = schedule(method.found());
            HandlerMethod other = names.putIfAbsent(schedule.name(), schedule.method());
            if (other != null) {
                throw schedule.method().error("VRD-E304", "has the schedule name " + schedule.name() + ", as " + other.label() + " has",
                    "Set another name in one of the @VardeScheduled annotations.", SCHEDULE_DOC, null);
            }
            varde.registerInternal(InternalTopic.configured(schedule.topic(), TypeRef.of(Void.class), _ -> {}, method.call()::run));
            schedules.add(schedule);
        }
        return schedules;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static InternalTopic<?> topic(TaskMethod task) {
        HandlerMethod method = task.method();
        String name = task.topic();
        Duration timeout = null;
        try {
            if (name == null) {
                name = SpecResolver.requireName(Placeholders.resolve(task.name()), "The topic");
            }
            String written = Placeholders.resolve(task.options().executionTimeout());
            if (!written.isEmpty()) {
                timeout = Placeholders.duration(written);
            }
        } catch (RuntimeException e) {
            throw method.error("VRD-E304", "has a @VardeTask that can't be used: " + e.getMessage(),
                "Write a name such as welcome-email, and an executionTimeout such as 30s or PT2M.", TASK_DOC, e);
        }
        Duration executionTimeout = timeout;
        Consumer<TopicOptions.Builder> options = to -> configure(task.options(), executionTimeout, to);
        return InternalTopic.configured(name, (TypeRef) task.payload(), options, (TaskHandler) task.call()::run);
    }

    private static Schedule schedule(FoundSchedule found) {
        try {
            String name = SpecResolver.requireName(Placeholders.resolve(found.name()), "The schedule");
            String cron = Placeholders.resolve(found.cron());
            String rate = Placeholders.resolve(found.fixedRate());
            if (cron.isEmpty() == rate.isEmpty()) {
                throw new IllegalArgumentException("it needs either a cron expression or a fixedRate");
            }
            return new Schedule(found.method(), name, "scheduled." + name, cron.isEmpty() ? null : cron,
                rate.isEmpty() ? null : Placeholders.duration(rate), ZoneId.of(Placeholders.resolve(found.zone())));
        } catch (RuntimeException e) {
            throw found.method().error("VRD-E304", "has a @VardeScheduled that can't be used: " + e.getMessage(),
                "Write a cron expression such as 0 7 * * 1-5 or a fixedRate such as 15m, and a zone such as Europe/Oslo.",
                SCHEDULE_DOC, e);
        }
    }
}
