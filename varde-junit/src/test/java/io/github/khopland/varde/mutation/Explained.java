package io.github.khopland.varde.mutation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The changes that no test notices and that are fine, with the reason why. In the file, a line that starts at the margin names
 * one or more changes that share the indented reason below them. Lines with {@code #} are comments.
 */
final class Explained {

    private final Path file;
    private final Map<String, String> reasons = new LinkedHashMap<>();

    Explained(Path file) {
        this.file = file;
        List<String> names = new ArrayList<>();
        boolean reasonSeen = false;
        for (String line : read(file)) {
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            if (Character.isWhitespace(line.charAt(0))) {
                names.forEach(name -> reasons.merge(name, line.strip(), (a, b) -> a.isEmpty() ? b : a + " " + b));
                reasonSeen = true;
                continue;
            }
            if (reasonSeen) {
                names.clear();
                reasonSeen = false;
            }
            names.add(line.strip());
            if (reasons.put(line.strip(), "") != null) {
                throw new IllegalStateException(file + " names a change twice: " + line);
            }
        }
        reasons.forEach((name, reason) -> {
            if (reason.isEmpty()) {
                throw new IllegalStateException(file + " gives no reason for: " + name);
            }
        });
    }

    private static List<String> read(Path file) {
        try {
            return Files.readAllLines(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Prints what survived without an explanation, and the explanations that nothing needs anymore.
     *
     * @param ran      every change that was tried
     * @param survived those that no test noticed
     * @param timedOut those that took too long, though no test failed. That says nothing against an explanation, since it may
     *                 depend on how fast the machine is
     * @return whether the file and the run agree
     */
    boolean check(Set<String> ran, Set<String> survived, Set<String> timedOut) {
        List<String> unexplained = survived.stream().filter(name -> !reasons.containsKey(name)).toList();
        List<String> outdated = reasons.keySet().stream().filter(name -> ran.contains(name) && !survived.contains(name))
            .filter(name -> !timedOut.contains(name)).toList();
        System.out.printf("%n%d changes, %d noticed by a test, %d explained, %d not explained%n", ran.size(),
            ran.size() - survived.size(), survived.size() - unexplained.size(), unexplained.size());
        if (!unexplained.isEmpty()) {
            System.out.println("\nNo test notices these. Add a test, or say in " + file.getFileName() + " why that is fine:");
            unexplained.forEach(name -> System.out.println("  " + name));
        }
        if (!outdated.isEmpty()) {
            System.out.println("\nA test notices these now, so take them out of " + file.getFileName() + ":");
            outdated.forEach(name -> System.out.println("  " + name));
        }
        return unexplained.isEmpty() && outdated.isEmpty();
    }

    /** The explanations of changes that don't exist (anymore) among {@code all}. */
    List<String> unknown(Set<String> all) {
        return reasons.keySet().stream().filter(name -> !all.contains(name)).toList();
    }
}
