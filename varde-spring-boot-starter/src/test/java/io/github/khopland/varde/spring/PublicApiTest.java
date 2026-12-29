package io.github.khopland.varde.spring;

import io.github.khopland.varde.engine.SchemaScripts;
import java.lang.reflect.AnnotatedElement;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Member;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.core.type.classreading.CachingMetadataReaderFactory;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the modules offer to applications can be kept stable only if it does not take or return their internals.
 */
class PublicApiTest {

    private static final String INTERNAL = "io.github.khopland.varde.engine.";

    @Test
    void theApiOfNoModuleMentionsTheEngine() throws Exception {
        List<Class<?>> types = apiTypes();
        // One of each module, so that this keeps looking at all of them
        assertThat(types).extracting(Class::getName).contains("io.github.khopland.varde.Varde",
            "io.github.khopland.varde.junit.VardeTester", "io.github.khopland.varde.recurring.VardeScheduler",
            "io.github.khopland.varde.ratelimit.RateLimit",
            "io.github.khopland.varde.concurrency.AdaptiveConcurrency",
            "io.github.khopland.varde.spring.VardeAutoConfiguration",
            "io.github.khopland.varde.ui.VardeUiServer",
            "io.github.khopland.varde.pipeline.Pipeline");
        List<String> leaks = new ArrayList<>();
        for (Class<?> type : types) {
            Stream<AnnotatedElement> members = Stream.of(type.getDeclaredMethods(), type.getDeclaredConstructors(), type.getDeclaredFields())
                .flatMap(Arrays::stream);
            members.filter(member -> isApi((Member) member)).map(PublicApiTest::signature).filter(text -> text.contains(INTERNAL)).forEach(leaks::add);
            Stream.concat(Stream.ofNullable(type.getGenericSuperclass()), Arrays.stream(type.getGenericInterfaces()))
                .filter(parent -> parent.getTypeName().contains(INTERNAL)).forEach(parent -> leaks.add(type.getName() + " is a " + parent.getTypeName()));
        }
        assertThat(leaks).isEmpty();
    }

    private static List<Class<?>> apiTypes() throws Exception {
        var metadata = new CachingMetadataReaderFactory();
        List<Class<?>> types = new ArrayList<>();
        for (Resource resource : new PathMatchingResourcePatternResolver().getResources("classpath*:io/github/khopland/varde/**/*.class")) {
            String name = metadata.getMetadataReader(resource).getClassMetadata().getClassName();
            if (name.startsWith(INTERNAL) || name.endsWith("-info") || resource.getURL().getPath().contains("/test-classes/")) {
                continue;
            }
            Class<?> type = Class.forName(name, false, PublicApiTest.class.getClassLoader());
            boolean open = true;
            for (Class<?> outer = type; outer != null; outer = outer.getEnclosingClass()) {
                open &= Modifier.isPublic(outer.getModifiers()) || Modifier.isProtected(outer.getModifiers());
            }
            if (open && !SchemaScripts.class.isAssignableFrom(type)) { // a ServiceLoader takes only public classes
                types.add(type);
            }
        }
        return types;
    }

    private static boolean isApi(Member member) {
        return (Modifier.isPublic(member.getModifiers()) || Modifier.isProtected(member.getModifiers())) && !member.isSynthetic();
    }

    private static String signature(AnnotatedElement member) {
        return switch (member) {
            case Method method -> method.toGenericString();
            case Constructor<?> constructor -> constructor.toGenericString();
            case Field field -> field.toGenericString();
            default -> throw new IllegalArgumentException(member.toString());
        };
    }
}
