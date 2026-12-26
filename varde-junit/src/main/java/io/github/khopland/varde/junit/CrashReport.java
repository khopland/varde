package io.github.khopland.varde.junit;

import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * What a {@link CrashTest} has tried.
 *
 * @param points every place where the node could have died in the run without a crash, in order
 * @param tested the numbers of the points where it did
 */
public record CrashReport(List<Point> points, List<Integer> tested) {

    /**
     * A place where a node can die while it runs a task.
     *
     * @param number its place in the order in which a run gets to them, from 1
     * @param place what comes next or has just happened, such as {@code after INSERT INTO payment …}
     * @param code the line of the application that did it, if there is one
     * @param attempt which run of the task this is, from 1
     */
    public record Point(int number, String place, @Nullable String code, String topic, String identifier, int attempt) {
        @Override
        public String toString() {
            return "point " + number + ", " + place + (code == null ? "" : ", at " + code)
                + " (attempt " + attempt + " of task '" + identifier + "' on '" + topic + "')";
        }
    }

    public CrashReport {
        points = List.copyOf(points);
        tested = List.copyOf(tested);
    }

    /** The points that were left out, because there are more than the test may try or a run did not get to them. */
    public List<Point> skipped() {
        return points.stream().filter(point -> !tested.contains(point.number())).toList();
    }

    @Override
    public String toString() {
        StringBuilder text = new StringBuilder("Crashed at ").append(tested.size()).append(" of ").append(points.size()).append(" points");
        points.forEach(point -> text.append('\n').append(tested.contains(point.number()) ? "  tested  " : "  skipped ").append(point));
        return text.toString();
    }
}
