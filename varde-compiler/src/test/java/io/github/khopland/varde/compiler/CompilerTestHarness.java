package io.github.khopland.varde.compiler;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.StandardLocation;
import javax.tools.ToolProvider;

final class CompilerTestHarness {

    record SourceFile(String qualifiedName, String content) {}

    record CompilationResult(
        boolean success,
        List<Diagnostic<? extends JavaFileObject>> diagnostics,
        Path generatedSourcesDir
    ) {
        List<String> errors() {
            return diagnostics.stream()
                .filter(d -> d.getKind() == Diagnostic.Kind.ERROR)
                .map(d -> d.getMessage(Locale.ROOT))
                .toList();
        }

        List<String> warnings() {
            return diagnostics.stream()
                .filter(d -> d.getKind() == Diagnostic.Kind.WARNING || d.getKind() == Diagnostic.Kind.MANDATORY_WARNING)
                .map(d -> d.getMessage(Locale.ROOT))
                .toList();
        }

        String readGeneratedSource(String relativePath) {
            try {
                return Files.readString(generatedSourcesDir.resolve(relativePath), StandardCharsets.UTF_8);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private CompilerTestHarness() {}

    static CompilationResult compile(List<String> extraOptions, SourceFile... sources) {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        if (compiler == null) {
            throw new IllegalStateException("System JavaCompiler is not available");
        }
        try {
            Path tempDir = Files.createTempDirectory("varde-compiler-test-");
            Path classesDir = Files.createDirectories(tempDir.resolve("classes"));
            Path genDir = Files.createDirectories(tempDir.resolve("generated"));

            DiagnosticCollector<JavaFileObject> collector = new DiagnosticCollector<>();
            try (StandardJavaFileManager fm = compiler.getStandardFileManager(collector, Locale.ROOT, StandardCharsets.UTF_8)) {
                fm.setLocationFromPaths(StandardLocation.CLASS_OUTPUT, List.of(classesDir));
                fm.setLocationFromPaths(StandardLocation.SOURCE_OUTPUT, List.of(genDir));

                List<String> options = new ArrayList<>();
                options.add("-classpath");
                options.add(System.getProperty("java.class.path"));
                options.add("--release");
                options.add("25");
                options.addAll(extraOptions);

                List<JavaFileObject> units = new ArrayList<>();
                for (SourceFile sf : sources) {
                    units.add(new InMemorySource(sf.qualifiedName(), sf.content()));
                }

                JavaCompiler.CompilationTask task = compiler.getTask(null, fm, collector, options, null, units);
                task.setProcessors(List.of(new VardeCompilerProcessor()));
                boolean ok = Boolean.TRUE.equals(task.call());
                return new CompilationResult(ok, List.copyOf(collector.getDiagnostics()), genDir);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static CompilationResult compile(SourceFile... sources) {
        return compile(List.of(), sources);
    }

    private static final class InMemorySource extends SimpleJavaFileObject {
        private final String content;

        InMemorySource(String qualifiedName, String content) {
            super(URI.create("string:///" + qualifiedName.replace('.', '/') + Kind.SOURCE.extension), Kind.SOURCE);
            this.content = content;
        }

        @Override
        public CharSequence getCharContent(boolean ignoreEncodingErrors) {
            return content;
        }
    }
}
