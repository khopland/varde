package io.github.khopland.varde.engine;

import java.util.Arrays;
import java.util.List;
import java.util.function.ToIntFunction;

import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.VardeAdmin.AttemptKind;
import io.github.khopland.varde.VardeAdmin.Outcome;
import io.github.khopland.varde.VardeAdmin.QueueState;

/** The numbers that the tables have for the enums of the API. The SQL uses them too, so they never change. */
public final class Codes {

    private Codes() {
    }

    public static short of(Ordering ordering) {
        return switch (ordering) {
            case FIFO -> 0;
            case SINGULAR -> 1;
            case FAIR -> 2;
        };
    }

    public static Ordering ordering(int code) {
        return find(Ordering.values(), Codes::of, code);
    }

    static short of(LaneBlocking blocking) {
        return switch (blocking) {
            case NONE -> 0;
            case ON_DEAD_LETTER -> 1;
            case ON_DEAD_LETTER_AND_SUSPENDED -> 2;
        };
    }

    static LaneBlocking laneBlocking(int code) {
        return find(LaneBlocking.values(), Codes::of, code);
    }

    static short of(QueueState state) {
        return switch (state) {
            case READY -> 0;
            case ACTIVE -> 1;
            case SCHEDULED -> 2;
            case SUSPENDED -> 3;
        };
    }

    static short of(Outcome outcome) {
        return switch (outcome) {
            case SUCCEEDED -> 1;
            case CANCELLED -> 2;
            case EXPIRED -> 3;
            case DISCARDED -> 4;
            case FILTERED -> 5;
        };
    }

    static Outcome outcome(int code) {
        return find(Outcome.values(), Codes::of, code);
    }

    static List<Short> allOutcomes() {
        return Arrays.stream(Outcome.values()).map(Codes::of).toList();
    }

    static AttemptKind attemptKind(int code) {
        return switch (code) {
            case 0 -> AttemptKind.RETRY;
            case 1 -> AttemptKind.UNCOUNTED_RETRY;
            case 2 -> AttemptKind.DEAD_LETTER;
            default -> throw new IllegalArgumentException("Unknown AttemptKind code: " + code);
        };
    }

    static BatchInfo.State batchState(int code) {
        return switch (code) {
            case 0 -> BatchInfo.State.OPEN;
            case 1 -> BatchInfo.State.SEALED;
            case 2 -> BatchInfo.State.COMPLETED;
            case 3 -> BatchInfo.State.CANCELLED;
            default -> throw new IllegalArgumentException("Unknown BatchInfo.State code: " + code);
        };
    }

    private static <E extends Enum<E>> E find(E[] values, ToIntFunction<E> codeOf, int code) {
        for (E value : values) {
            if (codeOf.applyAsInt(value) == code) {
                return value;
            }
        }
        throw new IllegalArgumentException("Unknown " + values[0].getDeclaringClass().getSimpleName() + " code: " + code);
    }
}
