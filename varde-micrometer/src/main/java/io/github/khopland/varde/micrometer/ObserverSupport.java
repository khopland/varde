package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.List;
import java.util.Locale;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.VardeObserver;

import io.micrometer.observation.Observation;

/**
 * Shared tag names, outcome/status classifications, value formatters, and Observation scope
 * lifecycle helpers used across {@code varde-micrometer}.
 */
final class ObserverSupport {

    static final String SYSTEM_NAME = "varde";

    static final String TAG_TOPIC = "topic";
    static final String TAG_STEP = "step";
    static final String TAG_OUTCOME = "outcome";
    static final String TAG_STATUS = "status";
    static final String TAG_ATTEMPT = "attempt";
    static final String TAG_ALIVE = "alive";
    static final String TAG_SCHEDULE = "schedule";
    static final String TAG_MANUAL = "manual";
    static final String TAG_STATE = "state";
    static final String TAG_INDEX = "index";
    static final String TAG_LIMITER = "limiter";

    static final String OUTCOME_OK = "ok";
    static final String OUTCOME_ERROR = "error";
    static final String ATTEMPT_FIRST = "first";
    static final String ATTEMPT_RETRY = "retry";

    private ObserverSupport() {}

    static String outcomeTag(TaskEvent.Outcome outcome) {
        return switch (outcome) {
            case TaskEvent.Completed _ -> "succeeded";
            case TaskEvent.Cancelled _ -> "cancelled";
            case TaskEvent.Retried _ -> "retry";
            case TaskEvent.DeadLettered _ -> "dead_letter";
            case TaskEvent.Later _ -> "later";
            case TaskEvent.Waiting _ -> "waiting";
            case TaskEvent.Suspended _ -> "suspended";
            case TaskEvent.Filtered _ -> "filtered";
            case TaskEvent.LostClaim _ -> "lost_claim";
        };
    }

    static String stepOutcomeTag(boolean errored) {
        return errored ? OUTCOME_ERROR : OUTCOME_OK;
    }

    static String attemptTag(int failures) {
        return failures == 0 ? ATTEMPT_FIRST : ATTEMPT_RETRY;
    }

    static String pushStatusTag(PushResult.Status status) {
        return status.name().toLowerCase(Locale.ROOT);
    }

    static String taskIdValue(Task<?> task) {
        return Long.toString(task.id());
    }

    static String batchSizeValue(List<? extends Task<?>> tasks) {
        return Integer.toString(tasks.size());
    }

    static Duration nonNegativeDuration(long durationNanos) {
        return Duration.ofNanos(Math.max(0L, durationNanos));
    }

    static String contextualName(String operation, String topic) {
        return operation + " " + topic;
    }

    static VardeObserver.Scope openObservationScope(Observation observation) {
        observation.start();
        Observation.Scope scope = observation.openScope();
        return new VardeObserver.Scope() {
            @Override
            public void onError(Throwable error) {
                observation.error(error);
            }

            @Override
            public void close() {
                try {
                    scope.close();
                } finally {
                    observation.stop();
                }
            }
        };
    }
}
