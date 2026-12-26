package io.github.khopland.varde.compiler;

import com.sun.source.util.Trees;

import io.github.khopland.varde.compiler.ast.BuilderChainAnalyzer;
import io.github.khopland.varde.compiler.ast.CoreTypeAnalyzer;
import io.github.khopland.varde.compiler.ast.FlowMethodAnalyzer;
import io.github.khopland.varde.compiler.codegen.ClientGenerator;
import io.github.khopland.varde.compiler.schema.CompatibilityChecker;
import io.github.khopland.varde.compiler.schema.SchemaExtractor;
import io.github.khopland.varde.compiler.schema.SchemaLockfile;
import io.github.khopland.varde.compiler.schema.SchemaSnapshot;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import javax.annotation.processing.AbstractProcessor;
import javax.annotation.processing.ProcessingEnvironment;
import javax.annotation.processing.RoundEnvironment;
import javax.annotation.processing.SupportedAnnotationTypes;
import javax.annotation.processing.SupportedSourceVersion;
import javax.lang.model.SourceVersion;
import javax.lang.model.element.Element;
import javax.lang.model.element.TypeElement;

import org.jspecify.annotations.Nullable;

/**
 * {@code javac} annotation processor that performs compile-time linting of Varde workflows and
 * tasks, optional payload schema lockfile verification ({@code -Avarde.schema.lockfile=...}), and
 * optional typed client generation ({@code -Avarde.codegen=true}).
 */
@SupportedAnnotationTypes("*")
@SupportedSourceVersion(SourceVersion.RELEASE_25)
public final class VardeCompilerProcessor extends AbstractProcessor {

    public static final String OPTION_SCHEMA_LOCKFILE = "varde.schema.lockfile";
    public static final String OPTION_SCHEMA_MODE = "varde.schema.mode";
    public static final String OPTION_CODEGEN = "varde.codegen";
    public static final String OPTION_CODEGEN_PACKAGE = "varde.codegen.package";

    private @Nullable Trees trees;
    private @Nullable VardeTypes vardeTypes;
    private @Nullable Diagnostics diagnostics;
    private @Nullable DiscoveredModel model;
    private @Nullable AnnotationValidator annotationValidator;
    private @Nullable FlowMethodAnalyzer flowMethodAnalyzer;
    private @Nullable BuilderChainAnalyzer builderChainAnalyzer;
    private @Nullable CoreTypeAnalyzer coreTypeAnalyzer;
    private @Nullable ClientGenerator clientGenerator;
    private final Set<String> analyzedTypes = new HashSet<>();

    @Override
    public Set<String> getSupportedOptions() {
        Set<String> options = new LinkedHashSet<>();
        options.add(OPTION_SCHEMA_LOCKFILE);
        options.add(OPTION_SCHEMA_MODE);
        options.add(OPTION_CODEGEN);
        options.add(OPTION_CODEGEN_PACKAGE);
        for (VardeRule rule : VardeRule.values()) {
            options.add(Diagnostics.SEVERITY_OPTION_PREFIX + rule.name());
            options.add(Diagnostics.SEVERITY_OPTION_PREFIX + rule.name().toLowerCase(Locale.ROOT));
        }
        return options;
    }

    @Override
    public synchronized void init(ProcessingEnvironment processingEnv) {
        super.init(processingEnv);
        this.trees = Trees.instance(processingEnv);
        this.vardeTypes = new VardeTypes(processingEnv.getElementUtils(), processingEnv.getTypeUtils());
        this.diagnostics = new Diagnostics(processingEnv, trees);
        this.model = new DiscoveredModel();
        this.annotationValidator = new AnnotationValidator(vardeTypes, diagnostics, model);
        this.flowMethodAnalyzer = new FlowMethodAnalyzer(trees, vardeTypes, diagnostics, model);
        this.builderChainAnalyzer = new BuilderChainAnalyzer(trees, vardeTypes, diagnostics);
        this.coreTypeAnalyzer = new CoreTypeAnalyzer(trees, vardeTypes, diagnostics);

        Map<String, String> opts = processingEnv.getOptions();
        if ("true".equalsIgnoreCase(opts.get(OPTION_CODEGEN))) {
            this.clientGenerator = new ClientGenerator(
                processingEnv.getFiler(),
                vardeTypes,
                diagnostics,
                opts.get(OPTION_CODEGEN_PACKAGE)
            );
        }
    }

    @Override
    public boolean process(Set<? extends TypeElement> annotations, RoundEnvironment roundEnv) {
        if (vardeTypes == null || diagnostics == null || model == null
            || annotationValidator == null || flowMethodAnalyzer == null
            || builderChainAnalyzer == null || coreTypeAnalyzer == null) {
            return false;
        }

        if (!roundEnv.processingOver()) {
            for (Element root : roundEnv.getRootElements()) {
                if (root instanceof TypeElement typeElement) {
                    String fqn = typeElement.getQualifiedName().toString();
                    if (!analyzedTypes.add(fqn)) {
                        continue;
                    }
                    // Skip classes we generated in an earlier round
                    if (vardeTypes.findAnnotation(typeElement, "javax.annotation.processing.Generated") != null) {
                        continue;
                    }
                    annotationValidator.validateType(typeElement);
                    flowMethodAnalyzer.analyzeType(typeElement);
                    builderChainAnalyzer.analyzeType(typeElement);
                    coreTypeAnalyzer.analyzeType(typeElement);
                }
            }
            if (clientGenerator != null) {
                clientGenerator.generate(model);
            }
        } else {
            checkDuplicateNames();
            coreTypeAnalyzer.validatePersistedTypes(model);
            runSchemaLockfileIfConfigured();
        }
        return false;
    }

    private void checkDuplicateNames() {
        if (model == null || diagnostics == null) {
            return;
        }
        for (List<DiscoveredModel.NamedElement> entries : model.namesByKindAndValue().values()) {
            if (entries.size() <= 1) {
                continue;
            }
            DiscoveredModel.NamedElement first = entries.getFirst();
            for (int i = 1; i < entries.size(); i++) {
                DiscoveredModel.NamedElement dup = entries.get(i);
                diagnostics.report(
                    VardeRule.DUPLICATE_NAME,
                    dup.element(),
                    "Duplicate persisted " + dup.kind() + " name \"" + dup.name()
                        + "\" (already declared by " + first.origin() + ").",
                    "Give each " + dup.kind() + " a unique @VardeName."
                );
            }
        }
    }

    private void runSchemaLockfileIfConfigured() {
        if (vardeTypes == null || diagnostics == null || model == null) {
            return;
        }
        String lockfileOption = processingEnv.getOptions().get(OPTION_SCHEMA_LOCKFILE);
        if (lockfileOption == null || lockfileOption.isBlank()) {
            return;
        }
        Path lockfilePath = Path.of(lockfileOption.trim());
        String mode = processingEnv.getOptions().getOrDefault(OPTION_SCHEMA_MODE, "check")
            .trim().toLowerCase(Locale.ROOT);

        SchemaSnapshot current = new SchemaExtractor(vardeTypes).extract(model);

        if ("update".equals(mode)) {
            try {
                SchemaLockfile.write(lockfilePath, current);
                diagnostics.note("Updated schema lockfile: " + lockfilePath);
            } catch (IOException e) {
                diagnostics.reportGlobal(
                    VardeRule.SCHEMA_BREAKING_CHANGE,
                    "Failed to write schema lockfile " + lockfilePath + ": " + e.getMessage(),
                    "Ensure the lockfile path is writable."
                );
            }
            return;
        }

        if (!"check".equals(mode)) {
            diagnostics.reportGlobal(
                VardeRule.SCHEMA_BREAKING_CHANGE,
                "Unknown -Avarde.schema.mode='" + mode + "' (expected 'check' or 'update').",
                "Use -Avarde.schema.mode=check or -Avarde.schema.mode=update."
            );
            return;
        }

        if (!Files.exists(lockfilePath)) {
            diagnostics.reportGlobal(
                VardeRule.SCHEMA_BREAKING_CHANGE,
                "Schema lockfile does not exist: " + lockfilePath,
                "Generate the initial lockfile with -Avarde.schema.mode=update and commit it to git."
            );
            return;
        }

        try {
            SchemaSnapshot previous = SchemaLockfile.read(lockfilePath);
            List<CompatibilityChecker.Finding> findings = CompatibilityChecker.check(previous, current);
            for (CompatibilityChecker.Finding finding : findings) {
                if (finding.breaking()) {
                    diagnostics.reportGlobal(VardeRule.SCHEMA_BREAKING_CHANGE, finding.message(), finding.fix());
                } else {
                    diagnostics.note("Schema rolling-deploy caution: " + finding.message() + " (" + finding.fix() + ")");
                }
            }
        } catch (IOException e) {
            diagnostics.reportGlobal(
                VardeRule.SCHEMA_BREAKING_CHANGE,
                "Failed to read schema lockfile " + lockfilePath + ": " + e.getMessage(),
                "Regenerate the lockfile with -Avarde.schema.mode=update."
            );
        }
    }
}
