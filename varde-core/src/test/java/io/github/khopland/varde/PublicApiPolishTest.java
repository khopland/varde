package io.github.khopland.varde;

import io.github.khopland.varde.extension.SpecResolver;

import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for public API validation, Topic draft builder parity, TopicScope cross-engine
 * isolation, and SpecResolver GenericArrayType / JDK dynamic proxy handling.
 */
class PublicApiPolishTest {

    interface DemoTopic extends TopicSpec<String> {}

    interface ArrayBaseTopic<X> extends TopicSpec<X[]> {}

    interface StringArrayTopic extends ArrayBaseTopic<String> {}

    interface ListArrayBaseTopic<X> extends TopicSpec<List<X>[]> {}

    interface StringListArrayTopic extends ListArrayBaseTopic<String> {}

    interface ProxiedUserTopic extends TopicSpec<String> {}

    @Test
    void retryPolicyRejectsNaNAndInfinityForMultiplierAndJitter() {
        assertThatIllegalArgumentException().isThrownBy(() ->
            new RetryPolicy(Duration.ofSeconds(1), Double.NaN, Duration.ofSeconds(10), 0.2, 3, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new RetryPolicy(Duration.ofSeconds(1), Double.POSITIVE_INFINITY, Duration.ofSeconds(10), 0.2, 3, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new RetryPolicy(Duration.ofSeconds(1), Double.NEGATIVE_INFINITY, Duration.ofSeconds(10), 0.2, 3, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new RetryPolicy(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(10), Double.NaN, 3, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new RetryPolicy(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(10), Double.POSITIVE_INFINITY, 3, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new RetryPolicy(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(10), Double.NEGATIVE_INFINITY, 3, null));

        assertThatIllegalArgumentException().isThrownBy(() -> RetryPolicy.standard().withMultiplier(Double.NaN));
        assertThatIllegalArgumentException().isThrownBy(() -> RetryPolicy.standard().withMultiplier(Double.POSITIVE_INFINITY));
        assertThatIllegalArgumentException().isThrownBy(() -> RetryPolicy.standard().withJitter(Double.NaN));
        assertThatIllegalArgumentException().isThrownBy(() -> RetryPolicy.standard().withJitter(Double.POSITIVE_INFINITY));
    }

    @Test
    void decisionCompactConstructorsRejectNegativeDurations() {
        RuntimeException boom = new RuntimeException("boom");
        assertThatIllegalArgumentException().isThrownBy(() ->
            new Decision.Retry(boom, Duration.ofMillis(-1), true));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new Decision.Later(Duration.ofSeconds(-5)));

        // Zero and null retryAfter remain valid
        assertThat(new Decision.Retry(boom, Duration.ZERO, true).retryAfter()).isEqualTo(Duration.ZERO);
        assertThat(new Decision.Retry(boom, null, true).retryAfter()).isNull();
        assertThat(new Decision.Later(Duration.ZERO).delay()).isEqualTo(Duration.ZERO);
    }

    @Test
    void taskDraftAndVardeAdminRejectNullHeaderKeysAndValuesAndInvalidSelectors() {
        Map<String, String> nullKey = new HashMap<>();
        nullKey.put(null, "v");
        Map<String, String> nullValue = new HashMap<>();
        nullValue.put("k", null);

        assertThatNullPointerException().isThrownBy(() ->
            TaskDraft.builder(DemoTopic.class, "id-1").headers(nullKey));
        assertThatNullPointerException().isThrownBy(() ->
            TaskDraft.builder(DemoTopic.class, "id-1").headers(nullValue));

        assertThatIllegalArgumentException().isThrownBy(() ->
            new VardeAdmin.ManualTask("id-1", "json", null, nullKey, Insertion.APPEND, null, false, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new VardeAdmin.ManualTask("id-1", "json", null, nullValue, Insertion.APPEND, null, false, null));

        assertThatIllegalArgumentException().isThrownBy(() ->
            VardeAdmin.Selector.builder("   "));
        assertThatIllegalArgumentException().isThrownBy(() ->
            new VardeAdmin.Selector("  ", null, null, null, null, null, null, null, null, null, null, 0, 0, Map.of(), 10));
        assertThatIllegalArgumentException().isThrownBy(() ->
            VardeAdmin.Selector.builder("demo").afterTaskId(-1).limit(10).build());
        assertThatIllegalArgumentException().isThrownBy(() ->
            VardeAdmin.Selector.builder("demo").headers(nullKey).limit(10).build());
        assertThatIllegalArgumentException().isThrownBy(() ->
            VardeAdmin.Selector.builder("demo").headers(nullValue).limit(10).build());
        assertThatIllegalArgumentException().isThrownBy(() ->
            new VardeAdmin.Selector("demo", null, null, null, null, null, null, null, null, null, null, 0, 0, nullValue, 10));
    }

    @Test
    void vardeBuilderRejectsBlankNodeNameAndNegativeShutdownDrainTimeout() {
        DataSource dummy = (DataSource) Proxy.newProxyInstance(
            DataSource.class.getClassLoader(), new Class<?>[]{DataSource.class}, (_, _, _) -> null);

        assertThatIllegalArgumentException().isThrownBy(() -> Varde.builder(dummy).nodeName(""));
        assertThatIllegalArgumentException().isThrownBy(() -> Varde.builder(dummy).nodeName("   "));
        assertThatIllegalArgumentException().isThrownBy(() ->
            Varde.builder(dummy).shutdownDrainTimeout(Duration.ofMillis(-1)));
        // Zero drain timeout is valid
        assertThat(Varde.builder(dummy).shutdownDrainTimeout(Duration.ZERO)).isNotNull();
    }

    @Test
    void connectionDraftBuilderAndTaskDraftBuilderSupportSuspendedParity() {
        Varde dummyVarde = (Varde) Proxy.newProxyInstance(
            Varde.class.getClassLoader(),
            new Class<?>[]{Varde.class},
            (proxy, method, args) -> {
                if ("topic".equals(method.getName())) {
                    @SuppressWarnings("unchecked")
                    Class<? extends TopicSpec<String>> cls = (Class<? extends TopicSpec<String>>) args[0];
                    SpecResolver.TopicDescriptor<String> d = SpecResolver.resolveTopic(cls);
                    return new Topic<>((Varde) proxy, d.name(), d.payloadType());
                }
                if ("on".equals(method.getName())) {
                    return Proxy.newProxyInstance(
                        Varde.Pusher.class.getClassLoader(), new Class<?>[]{Varde.Pusher.class}, (_, _, _) -> null);
                }
                return null;
            });
        Connection dummyConn = (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(), new Class<?>[]{Connection.class}, (_, _, _) -> null);
        @SuppressWarnings("unchecked")
        Task<String> dummyTask = (Task<String>) Proxy.newProxyInstance(
            Task.class.getClassLoader(), new Class<?>[]{Task.class}, (_, _, _) -> null);

        Topic<String> topic = dummyVarde.topic(DemoTopic.class);

        TaskDraft<String> connSuspended = topic.on(dummyConn).draft("c1", "p").suspended().build();
        assertThat(connSuspended.suspended()).isTrue();
        assertThat(connSuspended.suspendReason()).isNull();

        TaskDraft<String> connSuspendedReason = topic.on(dummyConn).draft("c2", "p").suspended("hold").build();
        assertThat(connSuspendedReason.suspended()).isTrue();
        assertThat(connSuspendedReason.suspendReason()).isEqualTo("hold");

        TaskDraft<String> taskSuspended = topic.from(dummyTask).draft("t1", "p").suspended().build();
        assertThat(taskSuspended.suspended()).isTrue();
        assertThat(taskSuspended.suspendReason()).isNull();

        TaskDraft<String> taskSuspendedReason = topic.from(dummyTask).draft("t2", "p").suspended("manual").build();
        assertThat(taskSuspendedReason.suspended()).isTrue();
        assertThat(taskSuspendedReason.suspendReason()).isEqualTo("manual");
    }

    @Test
    void specResolverGenericArrayTypeImplementsValueEqualityAndJdkProxyHandling() {
        Type t1 = SpecResolver.resolveTypeArgument(StringListArrayTopic.class, TopicSpec.class, 0);
        Type t2 = SpecResolver.resolveTypeArgument(StringListArrayTopic.class, TopicSpec.class, 0);
        assertThat(t1).isInstanceOf(GenericArrayType.class);
        assertThat(t1).isEqualTo(t2);
        assertThat(t1.hashCode()).isEqualTo(t2.hashCode());
        assertThat(t1.toString()).endsWith("[]");

        // Compare against a JDK-constructed GenericArrayType via TypeRef
        Type jdkType = new TypeRef<List<String>[]>() {}.type();
        assertThat(t1).isEqualTo(jdkType);
        assertThat(t1.hashCode()).isEqualTo(jdkType.hashCode());

        // JDK dynamic proxy implementing a user TopicSpec interface resolves cleanly
        Object userProxy = Proxy.newProxyInstance(
            ProxiedUserTopic.class.getClassLoader(),
            new Class<?>[]{ProxiedUserTopic.class},
            (_, _, _) -> null);
        assertThat(SpecResolver.unwrapProxy(userProxy.getClass())).isEqualTo(userProxy.getClass());
        SpecResolver.TopicDescriptor<?> desc = SpecResolver.resolveTopicRaw(userProxy.getClass());
        assertThat(desc.name()).isEqualTo("proxied-user");
        assertThat(desc.payloadType()).isEqualTo(TypeRef.of(String.class));

        // JDK dynamic proxy implementing only raw TopicHandler (no named user spec) fails cleanly instead of "proxyN"
        Object rawProxy = Proxy.newProxyInstance(
            TopicHandler.class.getClassLoader(),
            new Class<?>[]{TopicHandler.class},
            (_, _, _) -> null);
        assertThatThrownBy(() -> SpecResolver.resolveName(rawProxy.getClass(), TopicSpec.class, Collections.emptySet()))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("JDK dynamic proxy");
    }

    @Test
    void topicScopeDoesNotSilentlyStageCrossEnginePushes() throws Exception {
        try (EmbeddedPostgres pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start()) {
            HikariConfig cfg = new HikariConfig();
            cfg.setJdbcUrl(pg.getJdbcUrl("postgres", "postgres"));
            cfg.setMaximumPoolSize(8);
            try (HikariDataSource ds = new HikariDataSource(cfg)) {
                CountDownLatch engineBDone = new CountDownLatch(1);
                CountDownLatch sourceDone = new CountDownLatch(1);
                AtomicReference<PushResult> crossPushResult = new AtomicReference<>();
                AtomicReference<String> engineBReceived = new AtomicReference<>();
                AtomicReference<Varde> engineBRef = new AtomicReference<>();

                @VardeName("cross.target")
                final class TargetHandler implements TopicHandler<String> {
                    @Override
                    public Decision handle(Task<String> task) {
                        engineBReceived.set(task.payload());
                        engineBDone.countDown();
                        return Decision.success();
                    }
                }

                @VardeName("cross.source")
                final class SourceHandler implements TopicHandler<String> {
                    @Override
                    public Decision handle(Task<String> task) {
                        // Inside engineA's handler, push through engineB.topic(...) -> must NOT stage onto engineA
                        PushResult res = engineBRef.get().topic(TargetHandler.class).push("from-a", "hello-b");
                        crossPushResult.set(res);
                        sourceDone.countDown();
                        return Decision.success();
                    }
                }

                try (Varde engineB = Varde.builder(ds)
                        .schema("engine_b")
                        .heartbeatInterval(Duration.ofMillis(200))
                        .nodeLease(Duration.ofSeconds(2))
                        .handler(new TargetHandler())
                        .build();
                     Varde engineA = Varde.builder(ds)
                        .schema("engine_a")
                        .heartbeatInterval(Duration.ofMillis(200))
                        .nodeLease(Duration.ofSeconds(2))
                        .handler(new SourceHandler())
                        .build()) {
                    engineBRef.set(engineB);
                    engineB.start();
                    engineA.start();

                    engineA.topic(SourceHandler.class).push("src-1", "go");
                    assertThat(engineBDone.await(5, TimeUnit.SECONDS)).isTrue();
                    assertThat(sourceDone.await(5, TimeUnit.SECONDS)).isTrue();
                    // Direct push onto engineB returned a real PushResult (not null staged result)
                    assertThat(crossPushResult.get()).isNotNull();
                    assertThat(engineBReceived.get()).isEqualTo("hello-b");
                    // engineA never created cross.target in its own schema
                    assertThat(engineA.admin().cluster().topics().stream().map(VardeAdmin.TopicInfo::name))
                        .doesNotContain("cross.target");
                }
            }
        }
    }
}
