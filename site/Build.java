/// Builds the documentation site: every release, and what is checked out as "main".
///
///     java site/Build.java
///
/// The pages are README.md, CHANGELOG.md and docs/ as they are, in the same places, so links between them work here and on
/// GitHub. Links to other files go to GitHub, at the same version. The menu is the table under "Documentation" in the README.
/// mdBook turns each version into a book in site/target/site, and then every link and heading on it is checked.

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;


static final String REPOSITORY = "https://github.com/khopland/varde";
static final Path SITE = Path.of("site");
static final Path WORK = SITE.resolve("target");
static final Path OUT = WORK.resolve("site");

static final String MDBOOK = "0.5.4";
/// From the digests on https://github.com/rust-lang/mdBook/releases
static final Map<String, String> MDBOOK_SHA256 = Map.of(
    "aarch64-apple-darwin", "03e8a6d8b13a2971e0b3280affd03b388373c1485e26f73407c3a76b0b1838df",
    "x86_64-apple-darwin", "a47d7bf0d5d670cff9ee6cce95537cbeb62dc10704d9e7131ffbd13e2b59a5de",
    "aarch64-unknown-linux-musl", "753e5c5c363ee8a56972344dcf91466f005a51db84a7aeffe427ae3ef83d6d44",
    "x86_64-unknown-linux-musl", "5222beabd3e37dc5be0d18ff99b79058469354db5c220153a1b92db5ba12be89");

/// One version of the documentation. `ref` is what links to GitHub use, `pages` its HTML files.
record Version(String name, String ref, List<String> pages) {
    boolean isRelease() {
        return !name.equals("main");
    }
}

void main() throws Exception {
    if (!Files.exists(SITE.resolve("Build.java"))) {
        throw new IllegalStateException("Run this from the root of the repository");
    }
    Path mdbook = mdbook();
    delete(OUT);

    List<Version> versions = new ArrayList<>();
    versions.add(new Version("main", "main", stage("main", null)));
    for (String tag : run("git", "tag", "--list", "v*", "--sort=-v:refname").lines().toList()) {
        // Before 0.2 there was no documentation but the README, and release candidates have the pages of the release
        if (tag.matches("v\\d+\\.\\d+\\.\\d+") && !run("git", "ls-tree", "--name-only", tag, "docs/tasks.md").isBlank()) {
            versions.add(new Version(tag.substring(1), tag, stage(tag.substring(1), tag)));
        }
    }

    List<String> problems = new ArrayList<>();
    for (Version version : versions) {
        writeBook(version, versions);
        run(mdbook.toString(), "build", book(version.name).toString(), "--dest-dir", OUT.resolve(version.name).toAbsolutePath().toString());
        List<String> broken = brokenLinks(OUT.resolve(version.name));
        broken.forEach(link -> IO.println((version.isRelease() ? "warning: " : "error: ") + version.name + "/" + link));
        if (!version.isRelease()) { // nobody can mend a page of a release
            problems.addAll(broken);
        }
        IO.println("Built " + version.name + ", " + version.pages.size() + " pages");
    }
    writeRoot(versions);
    if (!problems.isEmpty()) {
        System.exit(1);
    }
    IO.println("Open " + OUT.resolve("index.html").toUri());
}

Path book(String version) {
    return WORK.resolve("books").resolve(version);
}

/// Copies the Markdown of a version, or of the working tree if `tag` is null, and returns its pages.
List<String> stage(String version, String tag) throws Exception {
    Path source = book(version).resolve("src");
    delete(book(version));
    Files.createDirectories(source);
    if (tag != null) {
        Path archive = book(version).resolve("source.tar");
        run("git", "archive", "--output", archive.toString(), tag, "README.md", "CHANGELOG.md", "docs");
        run("tar", "-xf", archive.toString(), "-C", source.toString());
    } else {
        run("cp", "-R", "README.md", "CHANGELOG.md", "docs", source.toString());
    }

    String readme = Files.readString(source.resolve("README.md"));
    Set<String> menu = new LinkedHashSet<>(List.of("README.md"));
    for (String row : section(readme, "## Documentation").lines().filter(line -> line.startsWith("| ")).toList()) {
        LINK.matcher(row.split(" \\| ")[0]).results().map(link -> link.group(2)).forEach(menu::add);
    }
    menu.add("CHANGELOG.md");

    StringBuilder summary = new StringBuilder();
    for (String page : menu) {
        String title = Files.readString(source.resolve(page)).lines().filter(line -> line.startsWith("# ")).findFirst().orElseThrow();
        summary.append("- [").append(page.equals("README.md") ? "Introduction" : title.substring(2)).append("](").append(page).append(")\n");
    }
    for (Path page : files(source, ".md")) {
        String name = source.relativize(page).toString();
        if (!menu.contains(name)) {
            throw new IllegalStateException(version + ": " + name + " is missing in the table under Documentation in README.md");
        }
        Files.writeString(page, linkOutside(Files.readString(page), name, tag == null ? "HEAD" : tag, tag == null ? "main" : tag, source));
    }
    Files.writeString(source.resolve("SUMMARY.md"), summary);
    return menu.stream().map(page -> page.replace("README.md", "index.md").replace(".md", ".html")).toList();
}

static final Pattern LINK = Pattern.compile("(\\]\\()([^)#\\s]*)(#[^)\\s]*)?\\)");

/// Points links to files that are not on the site at GitHub. A link to a file that doesn't exist is left, and found later.
String linkOutside(String markdown, String page, String commit, String ref, Path source) {
    return LINK.matcher(markdown).replaceAll(link -> {
        String target = link.group(2);
        String anchor = Objects.requireNonNullElse(link.group(3), "");
        if (target.isEmpty() || target.contains(":")) {
            return Matcher.quoteReplacement(link.group());
        }
        String path = Path.of(page).resolveSibling(target).normalize().toString();
        if (Files.exists(source.resolve(path))) {
            // mdBook calls the page of README.md index.html, but leaves links to it
            return Matcher.quoteReplacement("](" + target.replace("README.md", "index.md") + anchor + ")");
        }
        String type = tryRun("git", "cat-file", "-t", commit + ":" + path).strip();
        return Matcher.quoteReplacement(switch (type) {
            case "blob" -> "](" + REPOSITORY + "/blob/" + ref + "/" + path + anchor + ")";
            case "tree" -> "](" + REPOSITORY + "/tree/" + ref + "/" + path + anchor + ")";
            default -> link.group();
        });
    });
}

void writeBook(Version version, List<Version> versions) throws IOException {
    Path book = book(version.name);
    for (String file : List.of("book.toml", "versions.css")) {
        Files.copy(SITE.resolve(file), book.resolve(file));
    }
    String list = versions.stream()
        .map(v -> "{name: '" + v.name + "', pages: ['" + String.join("', '", v.pages) + "']}")
        .collect(Collectors.joining(",\n  ", "[\n  ", "\n]"));
    Files.writeString(book.resolve("versions.js"), Files.readString(SITE.resolve("versions.js"))
        .replace("/* versions */ []", list)
        .replace("/* current */ ''", "'" + version.name + "'"));
}

/// The address without a version leads to the newest release, for each page, so that links from elsewhere can stay.
void writeRoot(List<Version> versions) throws IOException {
    Version newest = versions.stream().filter(Version::isRelease).findFirst().orElse(versions.getFirst());
    for (String page : newest.pages) {
        Path file = OUT.resolve(page);
        Files.createDirectories(file.getParent());
        String target = "../".repeat(Path.of(page).getNameCount() - 1) + newest.name + "/" + page;
        Files.writeString(file, """
            <!doctype html>
            <html lang="en">
            <meta charset="utf-8">
            <title>Varde</title>
            <link rel="canonical" href="%1$s">
            <script>location.replace('%1$s' + location.hash)</script>
            <meta http-equiv="refresh" content="1; url=%1$s">
            <a href="%1$s">The documentation of the newest release</a>
            """.formatted(target));
    }
    Files.writeString(OUT.resolve("404.html"), """
        <!doctype html>
        <html lang="en">
        <meta charset="utf-8">
        <title>Page not found - Varde</title>
        <p>This page doesn't exist. It may be in another version of <a href="/varde/">the documentation</a>.</p>
        """);
}

/// Every link to a file that isn't there, or to a heading that isn't on its page.
List<String> brokenLinks(Path site) throws IOException {
    Map<Path, Set<String>> ids = new HashMap<>();
    Map<Path, String> pages = new TreeMap<>();
    for (Path page : files(site, ".html")) {
        String html = Files.readString(page);
        pages.put(page, html);
        ids.put(page, Pattern.compile("\\sid=\"([^\"]+)\"").matcher(html).results().map(id -> id.group(1)).collect(Collectors.toSet()));
    }
    List<String> broken = new ArrayList<>();
    pages.forEach((page, html) -> Pattern.compile("<a [^>]*?href=\"([^\"#]*)(?:#([^\"]*))?\"").matcher(html).results().forEach(link -> {
        String file = link.group(1);
        if (file.contains(":") || page.endsWith("404.html") || page.endsWith("toc.html")) {
            return;
        }
        Path target = file.isEmpty() ? page : page.resolveSibling(file).normalize();
        String id = link.group(2);
        if (!Files.exists(target) || id != null && !id.isEmpty() && ids.containsKey(target) && !ids.get(target).contains(id)) {
            broken.add(site.relativize(page) + " links to " + file + (id == null ? "" : "#" + id) + ", which doesn't exist");
        }
    }));
    return broken.stream().distinct().toList();
}

/// Downloads mdBook the first time.
Path mdbook() throws Exception {
    String cpu = System.getProperty("os.arch").equals("aarch64") ? "aarch64" : "x86_64";
    String platform = cpu + (System.getProperty("os.name").startsWith("Mac") ? "-apple-darwin" : "-unknown-linux-musl");
    Path directory = WORK.resolve("mdbook-" + MDBOOK + "-" + platform);
    Path binary = directory.resolve("mdbook");
    if (Files.exists(binary)) {
        return binary.toAbsolutePath();
    }
    Files.createDirectories(directory);
    Path archive = directory.resolve("mdbook.tar.gz");
    run("curl", "-fsSL", "--retry", "3", "--retry-all-errors", "-o", archive.toString(),
        "https://github.com/rust-lang/mdBook/releases/download/v" + MDBOOK + "/mdbook-v" + MDBOOK + "-" + platform + ".tar.gz");
    String actual = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(archive)));
    if (!actual.equals(MDBOOK_SHA256.get(platform))) {
        throw new IllegalStateException("mdBook for " + platform + " has the wrong checksum: " + actual);
    }
    run("tar", "-xzf", archive.toString(), "-C", directory.toString());
    return binary.toAbsolutePath();
}

String section(String markdown, String heading) {
    int start = markdown.indexOf(heading + "\n");
    int end = markdown.indexOf("\n## ", start + 1);
    return markdown.substring(start, end < 0 ? markdown.length() : end);
}

List<Path> files(Path directory, String extension) throws IOException {
    try (Stream<Path> files = Files.walk(directory)) {
        return files.filter(file -> file.toString().endsWith(extension)).sorted().toList();
    }
}

void delete(Path directory) throws IOException {
    if (Files.exists(directory)) {
        try (Stream<Path> files = Files.walk(directory)) {
            for (Path file : files.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(file);
            }
        }
    }
}

String run(String... command) throws Exception {
    Process process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
    String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    if (process.waitFor() != 0) {
        throw new IllegalStateException(String.join(" ", command) + " failed: " + output);
    }
    return output;
}

String tryRun(String... command) {
    try {
        Process process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.DISCARD).start();
        return new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
        throw new UncheckedIOException(e);
    }
}
