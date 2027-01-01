package io.github.khopland.varde.mutation;

import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.jspecify.annotations.Nullable;
import org.junit.platform.engine.CancellationToken;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.engine.discovery.DiscoverySelectors;
import org.junit.platform.launcher.TestExecutionListener;
import org.junit.platform.launcher.TestIdentifier;
import org.junit.platform.launcher.TestPlan;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherExecutionRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;

/**
 * Checks that the tests would notice a mistake in the claim statements: makes one small change at a time and runs the tests
 * about claims against it. A change that no test notices needs a test, or a reason in {@code sql-changes-explained.txt}.
 * {@code scripts/mutate.sh sql} starts it; see "Would the tests notice?" in docs/development.md.
 */
public final class SqlMutations {

    /** What says how a claim behaves, quick tests first. The first failure ends the run of a change. */
    private static final String TESTS = "ClaimStatementsTest,KeyedCursorTest,TaskStoreTest,DbTest,GuaranteesTest,LaneBlockingTest,FairOrderingTest,"
        + "CompleteAndClaimTest,ClaimHoldRaceTest,HotPathTest,SqlStateMachineRandomTest,HotStatementPlanTest,"
        + "IdlePollTest,WrongClockTest,VardeEngineTest";

    private static final String SQL = "io/github/khopland/varde/engine/sql/";

    record Mutant(String name, String statement, String sql) {}

    private SqlMutations() {}

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("run-tests")) {
            System.exit(runTests(args[1]) ? 0 : 1);
        }
        Options options = new Options(args);
        Path sources = Path.of("varde-core/src/main/resources/" + SQL);
        Explained explained = new Explained(Path.of(options.get("explained", "varde-junit/src/test/mutation/sql-changes-explained.txt")));
        List<Mutant> all = mutants(sources, options.get("family", "claim"));
        Set<String> names = new LinkedHashSet<>(all.stream().map(Mutant::name).toList());

        List<String> unknown = explained.unknown(names);
        if (!unknown.isEmpty()) {
            System.out.println("These changes are explained, but the statements don't have them anymore:");
            unknown.forEach(name -> System.out.println("  " + name));
            System.exit(1);
        }
        Pattern only = options.only();
        List<Mutant> chosen = options.shard(all.stream().filter(m -> only.matcher(m.name).find()).toList());
        if (options.has("list")) {
            chosen.forEach(m -> System.out.println(m.name));
            return;
        }
        Path tmp = Files.createTempDirectory("varde-sql-mutation");
        boolean agree;
        try (LeftServers servers = new LeftServers(tmp)) {
            agree = run(chosen, options, tmp, explained) && !servers.sawFailedStarts();
        } finally {
            LeftServers.delete(tmp);
        }
        System.exit(agree ? 0 : 1);
    }

    static List<Mutant> mutants(Path sources, String family) throws IOException {
        List<Mutant> out = new ArrayList<>();
        try (Stream<Path> files = Files.list(sources.resolve(family))) {
            for (Path file : files.sorted().toList()) {
                String statement = family + "/" + file.getFileName().toString().replace(".sql", "");
                for (SqlChanges.Change change : SqlChanges.of(Files.readString(file))) {
                    out.add(new Mutant(statement + ": " + change.name(), statement, change.sql()));
                }
            }
        }
        return out;
    }

    private static boolean run(List<Mutant> mutants, Options options, Path tmp, Explained explained) throws Exception {
        String tests = options.get("tests", TESTS);
        long start = System.nanoTime();
        Verdict unchanged = test(null, tests, tmp, Duration.ofMinutes(15));
        if (unchanged.killedBy != null) {
            System.out.println("The tests fail without a change already: " + unchanged.killedBy);
            return false;
        }
        Duration once = Duration.ofNanos(System.nanoTime() - start);
        System.out.printf("%d changes; the tests take %d s without one%n", mutants.size(), once.toSeconds());
        // A change can make a claim wait or repeat for good
        Duration limit = once.multipliedBy(3).plusSeconds(30);

        Set<String> survived = Collections.synchronizedSet(new LinkedHashSet<>());
        try (ExecutorService pool = Executors.newFixedThreadPool(Integer.parseInt(options.get("threads", "2")))) {
            List<Future<?>> running = new ArrayList<>();
            for (Mutant mutant : mutants) {
                running.add(pool.submit(() -> {
                    Verdict verdict = test(mutant, tests, tmp, limit);
                    if (verdict.killedBy == null) {
                        survived.add(mutant.name);
                    }
                    System.out.printf("%-8s %3d s  %s%s%n", verdict.killedBy == null ? "SURVIVED" : "noticed", verdict.took.toSeconds(),
                        mutant.name, verdict.killedBy == null ? "" : "\n                 by " + verdict.killedBy);
                    return null;
                }));
            }
            for (Future<?> one : running) {
                one.get();
            }
        }
        return explained.check(new LinkedHashSet<>(mutants.stream().map(Mutant::name).toList()), survived, Set.of());
    }

    private record Verdict(@Nullable String killedBy, Duration took) {}

    /** Runs the tests in a JVM of their own, which finds the changed statement before the real one. */
    private static Verdict test(@Nullable Mutant mutant, String tests, Path tmp, Duration limit) throws Exception {
        long start = System.nanoTime();
        Path dir = Files.createTempDirectory(tmp, "changed");
        Path file = dir.resolve(SQL + (mutant == null ? "none" : mutant.statement) + ".sql");
        Path log = dir.resolve("log");
        try {
            Files.createDirectories(file.getParent());
            if (mutant != null) {
                Files.writeString(file, mutant.sql);
            }
            List<String> command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-XX:ActiveProcessorCount=2", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"));
            command.addAll(LeftServers.jvmArgs(tmp));
            command.addAll(List.of("-cp", dir + File.pathSeparator + System.getProperty("java.class.path"),
                SqlMutations.class.getName(), "run-tests", tests));
            Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
            boolean ended = process.waitFor(limit.toMillis(), TimeUnit.MILLISECONDS);
            if (!ended) {
                process.destroyForcibly().waitFor(); // LeftServers stops its Postgres
            }
            Duration took = Duration.ofNanos(System.nanoTime() - start);
            if (ended && process.exitValue() == 0) {
                return new Verdict(null, took);
            }
            String by = Files.readAllLines(log).stream().filter(line -> line.startsWith("FAILED ")).findFirst()
                .map(line -> line.substring("FAILED ".length())).orElse(ended ? "the end of the JVM" : "taking too long");
            return new Verdict(by, took);
        } finally {
            LeftServers.delete(dir);
        }
    }

    private static boolean runTests(String names) {
        CancellationToken stop = CancellationToken.create();
        PrintStream out = System.out;
        boolean[] failed = new boolean[1];
        long[] succeeded = new long[1];
        TestExecutionListener listener = new TestExecutionListener() {
            @Override
            public void executionFinished(TestIdentifier test, TestExecutionResult result) {
                if (result.getStatus() == TestExecutionResult.Status.FAILED) {
                    synchronized (failed) {
                        if (!failed[0]) {
                            failed[0] = true;
                            out.println("FAILED " + test.getUniqueId().replaceAll("^.*\\.(\\w+)\\](?:/\\[\\S+?:(.*?)\\])?.*$", "$1 $2") + ": "
                                + result.getThrowable().map(e -> e.toString().lines().findFirst().orElse("")).orElse(""));
                        }
                    }
                    stop.cancel();
                } else if (test.isTest()) {
                    succeeded[0]++;
                }
            }

            @Override
            public void testPlanExecutionFinished(TestPlan plan) {
                out.println("Tests that passed: " + succeeded[0]);
            }
        };
        LauncherFactory.create().execute(LauncherExecutionRequestBuilder.request(
            LauncherDiscoveryRequestBuilder.request()
                .selectors(Stream.of(names.split(",")).map(SqlMutations::testClass).map(DiscoverySelectors::selectClass).toList()).build())
            .cancellationToken(stop).listeners(listener).build());
        return !failed[0] && succeeded[0] > 0;
    }

    private static Class<?> testClass(String name) {
        for (String of : List.of("engine.", "junit.")) {
            try {
                return Class.forName("io.github.khopland.varde." + of + name);
            } catch (ClassNotFoundException _) {
                // It is in the other one
            }
        }
        throw new IllegalArgumentException("There is no test " + name + " in varde-core or varde-junit");
    }
}
