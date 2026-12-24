package io.github.khopland.varde.mutation;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import javax.xml.parsers.DocumentBuilderFactory;

import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

/**
 * Checks that the tests would notice a mistake in the engine's code. PIT (pitest.org) makes one small change at a time and runs
 * the tests that reach it, quick ones first. A change that no test notices needs a test, or a reason in
 * {@code java-changes-explained.txt}. {@code scripts/mutate.sh java} starts it; see "Would the tests notice?" in
 * docs/development.md.
 */
public final class JavaMutations {

    private static final String ENGINE = "io.github.khopland.varde.engine.";
    /** The hooks are there for tests only. */
    private static final Set<String> LEFT_ALONE = Set.of("EngineTestHooks", "package-info");
    /** Nested classes that count as a class of their own, because one shard takes too long for them and the class around them. */
    private static final Set<String> APART = Set.of("TopicWorker$Slot");
    /** They look at the statements, not at the code. */
    private static final String TESTS_LEFT_OUT = ENGINE + "SqlResourcesTest," + ENGINE + "HotStatementPlanTest";

    private JavaMutations() {}

    public static void main(String[] args) throws Exception {
        Options options = new Options(args);
        Path core = Path.of("varde-core").toAbsolutePath();
        Path sources = core.resolve("src/main/java/" + ENGINE.replace('.', '/'));
        List<String> classes = options.shard(classes(sources, options.only()));
        System.out.println("Changes " + String.join(", ", classes));
        if (options.has("list")) {
            return;
        }
        Path dir = Files.createTempDirectory("varde-java-mutation");
        Path report = Path.of(options.get("report", "target/mutation"));
        int exit;
        boolean isVoid;
        try (LeftServers servers = new LeftServers(dir)) {
            exit = runPit(options, core, classes, dir, report);
            isVoid = servers.sawFailedStarts();
        } finally {
            LeftServers.delete(dir);
        }
        if (exit != 0 || isVoid) {
            System.exit(2); // it has been said why
        }
        Set<String> ran = new LinkedHashSet<>();
        Set<String> survived = new LinkedHashSet<>();
        read(report.resolve("mutations.xml"), sources, ran, survived);
        Explained explained = new Explained(Path.of(options.get("explained", "varde-junit/src/test/mutation/java-changes-explained.txt")));
        List<String> gone = explained.unknown(ran).stream().filter(name -> isIn(name, classes)).toList();
        boolean agree = explained.check(ran, survived);
        if (!gone.isEmpty()) {
            System.out.println("\nThese changes are explained, but the code doesn't have them anymore:");
            gone.forEach(name -> System.out.println("  " + name));
        }
        System.exit(agree && gone.isEmpty() ? 0 : 1);
    }

    /** The largest first, so that the shards get about the same. */
    private static List<String> classes(Path sources, Pattern only) throws IOException {
        try (Stream<Path> files = Files.list(sources)) {
            return files.filter(file -> file.toString().endsWith(".java"))
                .sorted(Comparator.comparingLong((Path file) -> -file.toFile().length()).thenComparing(Path::toString))
                .map(file -> file.getFileName().toString().replace(".java", ""))
                .flatMap(name -> Stream.concat(Stream.of(name), APART.stream().filter(nested -> nested.startsWith(name + "$"))))
                .filter(name -> !LEFT_ALONE.contains(name) && only.matcher(name).find()).toList();
        }
    }

    /** Whether a change, by its name in the report, is in one of these classes. */
    private static boolean isIn(String change, List<String> classes) {
        String nested = APART.stream().filter(name -> change.startsWith(name.replace('$', '.') + ".")).findFirst().orElse(null);
        return classes.contains(nested != null ? nested : change.split("[.:]", 2)[0]);
    }

    private static int runPit(Options options, Path core, List<String> classes, Path tmp, Path report) throws Exception {
        String classPath = System.getProperty("java.class.path");
        List<String> jvm = List.of("-XX:ActiveProcessorCount=2", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn",
            "-Dvarde.random.seeds=1", "-Dvarde.random.steps=2000",
            "-Djava.io.tmpdir=" + tmp, "-Dot.epg.working-dir=" + Path.of(System.getProperty("java.io.tmpdir"), "embedded-pg"));
        List<String> command = List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp", classPath,
            "org.pitest.mutationtest.commandline.MutationCoverageReport",
            "--classPath", classPath.replace(File.pathSeparatorChar, ','),
            "--mutableCodePaths", core.resolve("target/classes").toString(),
            "--sourceDirs", core.resolve("src/main/java").toString(),
            "--targetClasses", classes.stream().map(name -> ENGINE + name + "," + ENGINE + name + "$*").collect(Collectors.joining(",")),
            "--excludedClasses", APART.stream().filter(name -> !classes.contains(name)).map(name -> ENGINE + name + "*")
                .collect(Collectors.joining(",")),
            "--excludedMethods", "toString",
            "--targetTests", Stream.of(options.get("tests", "*Test").split(",")).map("io.github.khopland.varde.*."::concat)
                .collect(Collectors.joining(",")),
            "--excludedTestClasses", TESTS_LEFT_OUT,
            "--jvmArgs", String.join(",", jvm),
            "--threads", options.get("threads", "2"),
            // A test that waits for another thread takes a while longer on a busy machine
            "--timeoutConst", "10000",
            "--reportDir", report.toString(), "--timestampedReports=false", "--outputFormats", "XML,HTML");
        return new ProcessBuilder(command).inheritIO().start().waitFor();
    }

    /** Names each change by its place in words, which stays the same when lines move: class, method, what, and the line. */
    private static void read(Path xml, Path sources, Set<String> ran, Set<String> survived) throws Exception {
        NodeList all = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(xml.toFile()).getElementsByTagName("mutation");
        List<Element> changes = IntStream.range(0, all.getLength()).mapToObj(i -> (Element) all.item(i))
            .sorted(Comparator.comparing((Element e) -> text(e, "sourceFile")).thenComparingInt(e -> Integer.parseInt(text(e, "lineNumber")))
                .thenComparingInt(e -> Integer.parseInt(text(e, "index")))).toList();
        Map<String, List<String>> lines = new HashMap<>();
        Map<String, Integer> count = new HashMap<>();
        Map<String, Integer> outcomes = new TreeMap<>();
        for (Element change : changes) {
            String file = text(change, "sourceFile");
            List<String> source = lines.get(file);
            if (source == null) {
                source = Files.readAllLines(sources.resolve(file));
                lines.put(file, source);
            }
            String name = text(change, "mutatedClass").substring(ENGINE.length()).replace('$', '.') + "."
                + text(change, "mutatedMethod").replaceAll("^lambda\\$(\\w+)\\$\\d+$", "$1").replaceAll("^lambda\\$(.*)\\$\\d+$", "$1") + ": "
                + text(change, "description").replaceAll("\\b(?:[a-z]\\w*[./])+(?=[A-Z])", "").replaceAll(" for \\S+$", "").replaceAll("\\s+", " ").strip()
                + " [" + source.get(Integer.parseInt(text(change, "lineNumber")) - 1).strip() + "]";
            int nth = count.merge(name, 1, Integer::sum);
            if (nth > 1) {
                name += " #" + nth;
            }
            ran.add(name);
            String status = change.getAttribute("status");
            outcomes.merge(status, 1, Integer::sum);
            if (status.equals("SURVIVED") || status.equals("NO_COVERAGE")) {
                survived.add(name);
            }
        }
        System.out.println("\n" + outcomes);
    }

    private static String text(Element element, String tag) {
        return element.getElementsByTagName(tag).item(0).getTextContent();
    }
}
