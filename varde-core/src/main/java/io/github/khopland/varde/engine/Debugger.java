package io.github.khopland.varde.engine;

import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Whether this JVM is one that somebody debugs, and the timings that let a handler wait at a breakpoint there. A breakpoint
 * stops every thread, so the heartbeats too, and with the usual lease the node would lose the task that is being looked at.
 */
public final class Debugger {

    /** How long a node that is debugged keeps its tasks without a heartbeat, also if somebody kills it at a breakpoint. */
    public static final Duration NODE_LEASE = Duration.ofMinutes(5);
    /** How long its handlers may run, unless the application says so itself. */
    public static final Duration DEADLINE = Duration.ofDays(1);

    private Debugger() {}

    /**
     * Whether this JVM can only have started with a debugger at hand: it connected to one that waited for it, as an IDE does,
     * or it waited for one to connect. A production JVM with an open debug port does neither.
     */
    public static boolean startedThisJvm() {
        return started(Arguments.OF_THIS_JVM);
    }

    /** Whether a debugger could connect at all, now or later. */
    public static boolean isPossible() {
        return Arguments.OF_THIS_JVM.stream().anyMatch(Debugger::loadsAgent);
    }

    static boolean started(List<String> jvmArguments) {
        return jvmArguments.stream().filter(Debugger::loadsAgent).map(Debugger::options).anyMatch(options ->
            // With one of these two, the agent sleeps until something is thrown
            !options.containsKey("onthrow") && !options.containsKey("onuncaught")
                && (options.getOrDefault("server", "n").equals("n") || options.getOrDefault("suspend", "y").equals("y")));
    }

    private static boolean loadsAgent(String argument) {
        return argument.startsWith("-agentlib:jdwp") || argument.startsWith("-Xrunjdwp")
            || (argument.startsWith("-agentpath:") && argument.contains("jdwp"));
    }

    private static Map<String, String> options(String argument) {
        int start = argument.indexOf(argument.startsWith("-Xrunjdwp") ? ':' : '=');
        Map<String, String> options = new HashMap<>();
        for (String option : start < 0 ? new String[0] : argument.substring(start + 1).split(",", -1)) {
            int equals = option.indexOf('=');
            options.put(equals < 0 ? option : option.substring(0, equals), equals < 0 ? "" : option.substring(equals + 1));
        }
        return options;
    }

    private static final class Arguments {
        static final List<String> OF_THIS_JVM = read();

        private static List<String> read() {
            try {
                return List.copyOf(ManagementFactory.getRuntimeMXBean().getInputArguments());
            } catch (RuntimeException | LinkageError e) { // a runtime image may lack the module java.management
                return List.of();
            }
        }
    }
}
