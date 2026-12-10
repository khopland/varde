package io.github.khopland.varde.spring;

import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.RuntimeHintsRegistrar;
import org.springframework.aot.hint.TypeReference;

/**
 * Spring AOT / GraalVM Native Image hints for Varde: registers SQL schema/function scripts,
 * admin UI static assets, and reflective HikariCP getters used by {@code PoolInfo} and
 * {@link VardeHeartbeatPool}.
 */
public final class VardeRuntimeHints implements RuntimeHintsRegistrar {

    @Override
    public void registerHints(RuntimeHints hints, @Nullable ClassLoader classLoader) {
        hints.resources()
            .registerPattern("io/github/khopland/varde/db/*")
            .registerPattern("io/github/khopland/varde/recurring/db/*")
            .registerPattern("io/github/khopland/varde/crypto/db/*")
            .registerPattern("io/github/khopland/varde/ui/*");

        hints.reflection()
            .registerType(
                TypeReference.of("com.zaxxer.hikari.HikariDataSource"),
                MemberCategory.INVOKE_PUBLIC_METHODS);
    }
}
