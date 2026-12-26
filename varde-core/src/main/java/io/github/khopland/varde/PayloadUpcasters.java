package io.github.khopland.varde;

import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import io.github.khopland.varde.engine.VersionedCodec;
import io.github.khopland.varde.extension.SpecResolver;

import org.jspecify.annotations.Nullable;

/**
 * How to read payloads that older versions of the application have pushed. Each step names a version and its type, and turns
 * it into the next one, up to the type that the topic has now:
 *
 * {@snippet :
 * PayloadUpcasters upcasters = PayloadUpcasters.builder()
 *     .topic(OrderTopic.class, chain -> chain
 *         .from(1, OrderV1.class, v1 -> new OrderV2(v1.id(), v1.cents(), "USD"))
 *         .from(2, OrderV2.class, v2 -> new OrderV3(v2.id(), Money.of(v2.cents(), v2.currency()))))
 *     .build();
 * Varde.builder(dataSource).upcasters(upcasters);
 * }
 *
 * <p>Payloads are stored with their version, as {@code json;v=3}, from then on. One without a version counts as version 1. So
 * every application that pushes to the topic needs the same chain, or its payloads are taken for the oldest version.
 *
 * <p>In a rolling deploy, a node that still has the shorter chain can't read a newer version. It puts such tasks back, for up
 * to an hour after the push, until a node that can read them gets them. Nodes on Varde 0.3 don't check the version, and may take
 * such a payload for the old type. So have all nodes on a later one before the first chain is added.
 *
 * <p>When no task of an old version is left, not even among the dead letters, its step can go: a chain may begin at any
 * version. The versions after it keep their numbers.
 */
public final class PayloadUpcasters {

    private record Step(int version, TypeRef<?> type, PayloadUpcaster<?, ?> upcaster) {}

    /** The steps to one type: of one topic, or of all topics if {@code topic} is null. */
    private record Target(@Nullable String topic, Type type) {}

    private final Map<Target, List<Step>> chains;

    private PayloadUpcasters(Map<Target, List<Step>> chains) {
        this.chains = Map.copyOf(chains);
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * {@code codecs}, with the versions of this. {@link Varde.Builder#upcasters} does this with the codecs of the engine.
     * A payload type of an old version needs a codec as well.
     */
    public PayloadCodecs applyTo(PayloadCodecs codecs) {
        Objects.requireNonNull(codecs, "codecs");
        return chains.isEmpty() ? codecs : new PayloadCodecs() {
            private final Map<Target, VersionedCodec<?>> versioned = new ConcurrentHashMap<>();

            @Override
            public @Nullable PayloadCodec<?> codecFor(TypeRef<?> type) {
                return codecs.codecFor(type);
            }

            @Override
            public @Nullable PayloadCodec<?> codecFor(String topic, TypeRef<?> type) {
                List<Step> steps = chains.get(new Target(topic, type.type()));
                if (steps == null) {
                    steps = chains.get(new Target(null, type.type()));
                }
                if (steps == null) {
                    return codecs.codecFor(topic, type);
                }
                List<Step> chain = steps;
                return versioned.computeIfAbsent(new Target(topic, type.type()), _ -> versioned(codecs, topic, type, chain));
            }
        };
    }

    private static VersionedCodec<?> versioned(PayloadCodecs codecs, String topic, TypeRef<?> type, List<Step> steps) {
        List<VersionedCodec.Old> old = steps.stream()
            .map(step -> new VersionedCodec.Old(step.version, codec(codecs, topic, step.type), step.upcaster)).toList();
        return new VersionedCodec<>(codec(codecs, topic, type), old);
    }

    private static PayloadCodec<?> codec(PayloadCodecs codecs, String topic, TypeRef<?> type) {
        PayloadCodec<?> codec = codecs.codecFor(topic, type);
        if (codec == null) {
            throw new VardeException("No PayloadCodec for " + type.type().getTypeName()
                + ", which is a version of the payload of topic '" + topic + "'");
        }
        return codec;
    }

    /** Collects the chains of topics and types. */
    public static final class Builder {

        private final Map<Target, List<Step>> chains = new LinkedHashMap<>();

        private Builder() {}

        /** The versions of a topic's payload. The last step has to give the payload type of the topic. */
        public <T> Builder topic(Class<? extends TopicSpec<T>> topic, Function<Start, Chain<? extends T>> chain) {
            SpecResolver.TopicDescriptor<T> resolved = SpecResolver.resolveTopic(topic);
            return add(new Target(resolved.name(), resolved.payloadType().type()), chain);
        }

        /** The versions of a topic's payload, for a topic without a {@link TopicSpec}. */
        public <T> Builder topic(TopicRef<T> topic, Function<Start, Chain<? extends T>> chain) {
            return add(new Target(topic.name(), topic.payloadType().type()), chain);
        }

        /** The versions of a payload type, on every topic that has it and no chain of its own. */
        public <T> Builder type(Class<T> type, Function<Start, Chain<? extends T>> chain) {
            return type(TypeRef.of(type), chain);
        }

        public <T> Builder type(TypeRef<T> type, Function<Start, Chain<? extends T>> chain) {
            return add(new Target(null, type.type()), chain);
        }

        /** Adds all chains of {@code other}. */
        public Builder addAll(PayloadUpcasters other) {
            other.chains.forEach(this::add);
            return this;
        }

        private <T> Builder add(Target target, Function<Start, Chain<? extends T>> chain) {
            return add(target, chain.apply(new Start()).steps);
        }

        private Builder add(Target target, List<Step> steps) {
            if (chains.putIfAbsent(target, steps) != null) {
                throw new IllegalArgumentException("There are two chains of upcasters for "
                    + (target.topic != null ? "topic '" + target.topic + "'" : target.type.getTypeName()));
            }
            return this;
        }

        public PayloadUpcasters build() {
            return new PayloadUpcasters(chains);
        }
    }

    /** A chain without steps. */
    public static final class Start {

        private Start() {}

        /** Begins with the oldest version there still may be tasks of. {@code version} is 1 for payloads without a version. */
        public <F, N> Chain<N> from(int version, Class<F> type, PayloadUpcaster<F, N> upcaster) {
            return from(version, TypeRef.of(type), upcaster);
        }

        public <F, N> Chain<N> from(int version, TypeRef<F> type, PayloadUpcaster<F, N> upcaster) {
            Checks.atLeast(1, version, "version");
            return new Chain<>(List.of(), version, type, upcaster);
        }
    }

    /**
     * A chain that has got to version {@code T}.
     *
     * @param <T> what the last step gives
     */
    public static final class Chain<T> {

        private final List<Step> steps;

        private Chain(List<Step> before, int version, TypeRef<?> type, PayloadUpcaster<?, ?> upcaster) {
            List<Step> all = new ArrayList<>(before);
            all.add(new Step(version, Objects.requireNonNull(type, "type"), Objects.requireNonNull(upcaster, "upcaster")));
            this.steps = List.copyOf(all);
        }

        /** Goes on from what the last step gave. {@code version} is one more than there. */
        public <N> Chain<N> from(int version, Class<T> type, PayloadUpcaster<T, N> upcaster) {
            return from(version, TypeRef.of(type), upcaster);
        }

        public <N> Chain<N> from(int version, TypeRef<T> type, PayloadUpcaster<T, N> upcaster) {
            int expected = steps.getLast().version + 1;
            if (version != expected) {
                throw new IllegalArgumentException("The step after version " + (expected - 1) + " must be from version "
                    + expected + ", not " + version);
            }
            return new Chain<>(steps, version, type, upcaster);
        }
    }
}
