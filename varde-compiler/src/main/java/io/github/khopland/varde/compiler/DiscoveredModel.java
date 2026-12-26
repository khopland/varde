package io.github.khopland.varde.compiler;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.lang.model.element.Element;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.TypeMirror;

import org.jspecify.annotations.Nullable;

/**
 * Aggregated model of topics, workflows, signals, published states, and step result types
 * discovered across compilation rounds. Shared by duplicate-name checks, schema lockfile
 * generation, and opt-in typed client code generation.
 */
public final class DiscoveredModel {

    public record TopicEntry(
        String persistedName,
        TypeElement specType,
        @Nullable TypeMirror payloadType,
        boolean keyOnly
    ) {}

    public static final class WorkflowEntry {
        private final String persistedName;
        private final @Nullable TypeElement specType;
        private final @Nullable TypeMirror inputType;
        private final @Nullable TypeMirror outputType;
        private final Map<String, TypeMirror> signals = new LinkedHashMap<>();
        private final Set<TypeMirror> publishedStates = new LinkedHashSet<>();
        private final List<TypeMirror> stepResultTypes = new ArrayList<>();

        public WorkflowEntry(
            String persistedName,
            @Nullable TypeElement specType,
            @Nullable TypeMirror inputType,
            @Nullable TypeMirror outputType
        ) {
            this.persistedName = persistedName;
            this.specType = specType;
            this.inputType = inputType;
            this.outputType = outputType;
        }

        public String persistedName() {
            return persistedName;
        }

        public @Nullable TypeElement specType() {
            return specType;
        }

        public @Nullable TypeMirror inputType() {
            return inputType;
        }

        public @Nullable TypeMirror outputType() {
            return outputType;
        }

        public Map<String, TypeMirror> signals() {
            return signals;
        }

        public Set<TypeMirror> publishedStates() {
            return publishedStates;
        }

        public List<TypeMirror> stepResultTypes() {
            return stepResultTypes;
        }

        public void addSignal(String name, TypeMirror signalType) {
            signals.putIfAbsent(name, signalType);
        }

        public void addPublishedState(TypeMirror stateType) {
            publishedStates.add(stateType);
        }

        public void addStepResultType(TypeMirror resultType) {
            stepResultTypes.add(resultType);
        }
    }

    public record NamedElement(String kind, String name, Element element, String origin) {}

    private final Map<String, TopicEntry> topics = new LinkedHashMap<>();
    private final Map<String, WorkflowEntry> workflows = new LinkedHashMap<>();
    private final Map<String, List<NamedElement>> namesByKindAndValue = new LinkedHashMap<>();

    public void registerTopic(TopicEntry entry) {
        topics.putIfAbsent(entry.persistedName(), entry);
    }

    public WorkflowEntry getOrCreateWorkflow(
        String persistedName,
        @Nullable TypeElement specType,
        @Nullable TypeMirror inputType,
        @Nullable TypeMirror outputType
    ) {
        return workflows.computeIfAbsent(
            persistedName,
            k -> new WorkflowEntry(persistedName, specType, inputType, outputType)
        );
    }

    public void recordPersistedName(String kind, String name, Element element, String origin) {
        String key = kind + ":" + name;
        namesByKindAndValue.computeIfAbsent(key, k -> new ArrayList<>())
            .add(new NamedElement(kind, name, element, origin));
    }

    public Map<String, TopicEntry> topics() {
        return topics;
    }

    public Map<String, WorkflowEntry> workflows() {
        return workflows;
    }

    public Map<String, List<NamedElement>> namesByKindAndValue() {
        return namesByKindAndValue;
    }
}
