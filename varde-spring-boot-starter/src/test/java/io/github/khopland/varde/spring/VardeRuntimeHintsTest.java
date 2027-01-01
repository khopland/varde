package io.github.khopland.varde.spring;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeSet;
import javax.sql.DataSource;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.AttemptError;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.CompletedTask;
import io.github.khopland.varde.ConcurrencyOverride;
import io.github.khopland.varde.DeadLetterGroup;
import io.github.khopland.varde.DeletedTopic;
import io.github.khopland.varde.Diagnosis;
import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.IndexStats;
import io.github.khopland.varde.NodeInfo;
import io.github.khopland.varde.ReviveResult;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicQueueSnapshot;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.engine.SchemaScripts;

import io.github.khopland.varde.recurring.ScheduleInfo;
import org.junit.jupiter.api.Test;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.TypeReference;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class VardeRuntimeHintsTest {

    private static final String RESOURCE_ROOT = "io/github/khopland/varde/";

    @Test
    void registersAllClasspathResourcesUnderVardeNamespace() throws IOException {
        RuntimeHints hints = registerHints();
        PathMatchingResourcePatternResolver resolver =
            new PathMatchingResourcePatternResolver(getClass().getClassLoader());

        Resource[] resources = resolver.getResources("classpath*:" + RESOURCE_ROOT + "**");
        List<String> matchedPaths = new ArrayList<>();
        for (Resource resource : resources) {
            if (!resource.isReadable()) {
                continue;
            }
            String url = resource.getURL().toString();
            int jarSep = url.indexOf("!/");
            String searchIn = jarSep >= 0 ? url.substring(jarSep + 2) : url;
            int rootIdx = searchIn.lastIndexOf(RESOURCE_ROOT);
            if (rootIdx < 0) {
                continue;
            }
            String path = searchIn.substring(rootIdx);
            if (path.endsWith(".sql") || path.endsWith(".html") || path.endsWith(".js")) {
                matchedPaths.add(path);
            }
        }

        assertThat(matchedPaths)
            .as("classpath resources under %s", RESOURCE_ROOT)
            .isNotEmpty()
            .contains(
                "io/github/khopland/varde/db/V001__varde_schema.sql",
                "io/github/khopland/varde/engine/sql/task/push.sql");

        for (String path : matchedPaths) {
            assertThat(RuntimeHintsPredicates.resource().forResource(path))
                .as("resource hint should match %s", path)
                .accepts(hints);
        }
    }

    @Test
    void registersRepresentativeResourcesAcrossAllModules() {
        RuntimeHints hints = registerHints();

        List<String> representativePaths = List.of(
            "io/github/khopland/varde/db/V001__varde_schema.sql",
            "io/github/khopland/varde/engine/sql/admin/active_tasks.sql",
            "io/github/khopland/varde/engine/sql/claim/claim_fifo_body.sql",
            "io/github/khopland/varde/engine/sql/task/push.sql",
            "io/github/khopland/varde/ratelimit/sql/rate_limit_take.sql",
            "io/github/khopland/varde/db/V002__varde_recurring.sql",
            "io/github/khopland/varde/db/V005__varde_ratelimit.sql",
            "io/github/khopland/varde/ui/static/index.html");

        for (String path : representativePaths) {
            assertThat(RuntimeHintsPredicates.resource().forResource(path))
                .as("resource hint should match %s", path)
                .accepts(hints);
        }
    }

    @Test
    void registersHikariReflectionHint() {
        RuntimeHints hints = registerHints();

        assertThat(RuntimeHintsPredicates.reflection()
            .onType(TypeReference.of("com.zaxxer.hikari.HikariDataSource"))
            .withMemberCategory(MemberCategory.INVOKE_PUBLIC_METHODS))
            .accepts(hints);
    }

    @Test
    void registersTheDeadLettersOfTheActuator() {
        assertThat(RuntimeHintsPredicates.reflection()
            .onType(VardeActuatorEndpoint.RedactedTask.class)
            .withMemberCategories(MemberCategory.INVOKE_DECLARED_CONSTRUCTORS, MemberCategory.INVOKE_PUBLIC_METHODS))
            .accepts(registerHints());
    }

    @Test
    void registersTheCsrfTokenOfSpringSecurityOnlyWhenItIsThere() {
        TypeReference token = TypeReference.of("org.springframework.security.web.csrf.CsrfToken");
        assertThat(RuntimeHintsPredicates.reflection().onType(token).withMemberCategory(MemberCategory.INVOKE_PUBLIC_METHODS))
            .accepts(registerHints());

        RuntimeHints without = new RuntimeHints();
        new VardeRuntimeHints().registerHints(without, new FilteredClassLoader("org.springframework.security"));
        assertThat(without.reflection().getTypeHint(token)).isNull();
    }

    @Test
    void registersSchemaJdbcProxyHints() {
        RuntimeHints hints = registerHints();

        assertThat(RuntimeHintsPredicates.proxies().forInterfaces(DataSource.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.proxies().forInterfaces(Connection.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.proxies().forInterfaces(Statement.class)).accepts(hints);
    }

    /** A renamed class would leave a dead hint and a broken native image. */
    @Test
    void namesOnlyClassesThatExist() {
        List<String> names = registerHints().reflection().typeHints().map(hint -> hint.getType().getName())
            .filter(name -> !name.startsWith("io.agroal.")).toList(); // Quarkus's pool, which isn't on the class path here

        assertThat(names).hasSizeGreaterThan(70).allSatisfy(name -> Class.forName(name, false, getClass().getClassLoader()));
    }

    /** Quarkus turns off what GraalVM does for a {@link ServiceLoader}. */
    @Test
    void registersTheSchemaScriptsOfEveryModule() {
        RuntimeHints hints = registerHints();
        List<String> providers = ServiceLoader.load(SchemaScripts.class).stream().map(found -> found.type().getName()).toList();

        assertThat(RuntimeHintsPredicates.resource().forResource("META-INF/services/" + SchemaScripts.class.getName())).accepts(hints);
        assertThat(providers).hasSize(3).allMatch(name -> RuntimeHintsPredicates.reflection().onType(TypeReference.of(name))
            .withMemberCategory(MemberCategory.INVOKE_DECLARED_CONSTRUCTORS).test(hints));
    }

    /**
     * Every JSON record of the admin controllers and the dashboard server, found by reflection so new ones count, and
     * the records of the core that the dashboard server writes as they are, together with the records that they hold.
     */
    @Test
    void registersEveryJsonRecordOfTheAdminControllersAndTheDashboard() throws ClassNotFoundException {
        RuntimeHints hints = registerHints();
        List<Class<?>> owners = List.of(
            VardeAdminController.class,
            VardeAdminRequests.class,
            Class.forName("io.github.khopland.varde.ui.UiJson"),
            Class.forName("io.github.khopland.varde.ui.UiQueries"));

        List<String> records = new ArrayList<>();
        for (Class<?> owner : owners) {
            for (Class<?> nested : owner.getDeclaredClasses()) {
                if (nested.isRecord() && !Modifier.isPrivate(nested.getModifiers())) {
                    records.add(nested.getName());
                }
            }
        }
        for (Method method : Class.forName("io.github.khopland.varde.ui.UiJson").getDeclaredMethods()) {
            for (Type parameter : method.getGenericParameterTypes()) {
                Type type = parameter instanceof ParameterizedType list ? list.getActualTypeArguments()[0] : parameter;
                if (type instanceof Class<?> written && written.getName().startsWith("io.github.khopland.varde.")
                        && !written.isEnum() && !written.isInterface()) {
                    records.add(written.getName());
                }
            }
        }
        // What the dashboard writes directly without a DTO or wrapper method of its own
        List.of(
            VardeHealth.class,
            Diagnosis.class,
            AdminAction.class,
            TaskExplanation.class,
            BatchInfo.class,
            AttemptError.class,
            CompletedTask.class,
            ConcurrencyOverride.class,
            DeadLetterGroup.class,
            DeletedTopic.class,
            ReviveResult.class,
            ScheduleInfo.class,
            IndexStats.class,
            NodeInfo.class,
            TaskSummary.class,
            TopicQueueSnapshot.class
        ).forEach(type -> records.add(type.getName()));
        assertThat(records).contains(
            BatchInfo.class.getName(),
            VardeAdminRequests.DiscardDeadLettersRequest.class.getName(),
            "io.github.khopland.varde.ui.UiJson$TopicRow",
            "io.github.khopland.varde.ui.UiQueries$Capabilities");
        Set<String> all = new TreeSet<>();
        for (String name : records) {
            addWithWhatItHolds(Class.forName(name, false, getClass().getClassLoader()), all);
        }
        assertThat(all).contains(Diagnostic.class.getName(), Diagnostic.Location.class.getName());
        assertThat(all).as("types without a reflection hint").allMatch(name -> RuntimeHintsPredicates.reflection()
            .onType(TypeReference.of(name))
            .withMemberCategories(MemberCategory.INVOKE_DECLARED_CONSTRUCTORS, MemberCategory.INVOKE_PUBLIC_METHODS)
            .test(hints));
    }

    private static void addWithWhatItHolds(Type type, Set<String> found) {
        switch (type) {
            case ParameterizedType generic -> {
                for (Type argument : generic.getActualTypeArguments()) {
                    addWithWhatItHolds(argument, found);
                }
            }
            case Class<?> known when !known.isEnum() && !known.isInterface() && !known.isArray()
                    && known.getName().startsWith("io.github.khopland.varde.") -> {
                if (found.add(known.getName())) {
                    if (known.isRecord()) {
                        for (RecordComponent component : known.getRecordComponents()) {
                            addWithWhatItHolds(component.getGenericType(), found);
                        }
                    } else {
                        for (java.lang.reflect.Field field : known.getDeclaredFields()) {
                            if (!Modifier.isStatic(field.getModifiers())) {
                                addWithWhatItHolds(field.getGenericType(), found);
                            }
                        }
                    }
                }
            }
            default -> {}
        }
    }

    /** The hints of the starter, and the metadata in the jars of the other modules in the same form. */
    static RuntimeHints registerHints() {
        RuntimeHints hints = new RuntimeHints();
        ClassLoader loader = VardeRuntimeHintsTest.class.getClassLoader();
        new VardeRuntimeHints().registerHints(hints, loader);
        try {
            Resource[] files = new PathMatchingResourcePatternResolver(loader)
                .getResources("classpath*:META-INF/native-image/io.github.khopland.varde/*/reachability-metadata.json");
            assertThat(files).as("modules with metadata").hasSize(4);
            for (Resource file : files) {
                add(JsonMapper.shared().readTree(file.getContentAsByteArray()), hints);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return hints;
    }

    private static void add(JsonNode metadata, RuntimeHints hints) {
        for (JsonNode resource : metadata.path("resources")) {
            hints.resources().registerPattern(resource.required("glob").asString());
        }
        for (JsonNode entry : metadata.path("reflection")) {
            JsonNode type = entry.required("type");
            if (type.isObject()) {
                hints.proxies().registerJdkProxy(type.required("proxy").valueStream()
                    .map(name -> TypeReference.of(name.asString())).toArray(TypeReference[]::new));
                continue;
            }
            List<MemberCategory> members = new ArrayList<>();
            if (entry.path("allPublicMethods").asBoolean()) {
                members.add(MemberCategory.INVOKE_PUBLIC_METHODS);
            }
            if (entry.path("allDeclaredFields").asBoolean()) {
                members.add(MemberCategory.ACCESS_DECLARED_FIELDS);
            }
            if (entry.path("allDeclaredConstructors").asBoolean() || entry.at("/methods/0/name").asString().equals("<init>")) {
                members.add(MemberCategory.INVOKE_DECLARED_CONSTRUCTORS);
            }
            hints.reflection().registerType(TypeReference.of(type.asString()), members.toArray(MemberCategory[]::new));
        }
    }
}
