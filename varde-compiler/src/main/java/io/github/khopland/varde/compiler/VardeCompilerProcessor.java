package io.github.khopland.varde.compiler;

import com.sun.source.util.Trees;

import io.github.khopland.varde.compiler.ast.BuilderChainAnalyzer;
import io.github.khopland.varde.compiler.ast.CoreTypeAnalyzer;
import io.github.khopland.varde.compiler.ast.FlowMethodAnalyzer;

import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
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
 * tasks.
 */
@SupportedAnnotationTypes("*")
@SupportedSourceVersion(SourceVersion.RELEASE_25)
public final class VardeCompilerProcessor extends AbstractProcessor {

    private @Nullable Trees trees;
    private @Nullable VardeTypes vardeTypes;
    private @Nullable Diagnostics diagnostics;
    private @Nullable DiscoveredModel model;
    private @Nullable AnnotationValidator annotationValidator;
    private @Nullable FlowMethodAnalyzer flowMethodAnalyzer;
    private @Nullable BuilderChainAnalyzer builderChainAnalyzer;
    private @Nullable CoreTypeAnalyzer coreTypeAnalyzer;
    private final Set<String> analyzedTypes = new HashSet<>();

    @Override
    public Set<String> getSupportedOptions() {
        Set<String> options = new LinkedHashSet<>();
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
        } else {
            checkDuplicateNames();
            coreTypeAnalyzer.validatePersistedTypes(model);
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
}
