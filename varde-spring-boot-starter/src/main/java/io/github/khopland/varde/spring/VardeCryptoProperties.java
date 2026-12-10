package io.github.khopland.varde.spring;

import java.util.LinkedHashMap;
import java.util.Map;

import io.github.khopland.varde.crypto.VardeCrypto;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Spring Boot configuration properties under {@code varde.crypto.*}, bound only when
 * {@code varde-crypto} is on the classpath (kept apart from {@link VardeProperties} so binding
 * {@code varde.*} never needs the crypto classes).
 *
 * <pre>{@code
 * varde:
 *   crypto:
 *     keks:
 *       kek-2025: ${VARDE_KEK_2025}        # base64, 32 bytes
 *       kek-2026: ${VARDE_KEK_2026}
 *     active-kek-id: kek-2026              # required with more than one KEK
 *     subject-hash-key: ${VARDE_SUBJECT_HASH_KEY}  # base64, at least 32 bytes
 * }</pre>
 */
@ConfigurationProperties(prefix = "varde.crypto")
public class VardeCryptoProperties {

    private boolean enabled = true;
    private Map<String, String> keks = new LinkedHashMap<>();
    private @Nullable String activeKekId;
    private @Nullable String subjectHashKey;
    private VardeCrypto.OnShredded onShredded = VardeCrypto.OnShredded.CANCEL;
    private @Nullable Boolean migrateSchema;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /** Key encryption keys by id, each base64 of 32 bytes; they wrap the per-subject keys stored in Postgres. */
    public Map<String, String> getKeks() {
        return keks;
    }

    public void setKeks(Map<String, String> keks) {
        this.keks = keks;
    }

    /** The KEK that wraps new subject keys; may be left out when only one KEK is configured. */
    public @Nullable String getActiveKekId() {
        return activeKekId;
    }

    public void setActiveKekId(@Nullable String activeKekId) {
        this.activeKekId = activeKekId;
    }

    /** Base64 of at least 32 bytes; the HMAC key that turns subject ids into the hashes stored in Postgres. */
    public @Nullable String getSubjectHashKey() {
        return subjectHashKey;
    }

    public void setSubjectHashKey(@Nullable String subjectHashKey) {
        this.subjectHashKey = subjectHashKey;
    }

    /** What a handler does with a task whose subject has been shredded. */
    public VardeCrypto.OnShredded getOnShredded() {
        return onShredded;
    }

    public void setOnShredded(VardeCrypto.OnShredded onShredded) {
        this.onShredded = onShredded;
    }

    /** Whether to create {@code varde.crypto_key}; unset follows {@code varde.migrate-schema}. */
    public @Nullable Boolean getMigrateSchema() {
        return migrateSchema;
    }

    public void setMigrateSchema(@Nullable Boolean migrateSchema) {
        this.migrateSchema = migrateSchema;
    }

    public boolean resolveMigrateSchema(boolean globalDefault) {
        return migrateSchema != null ? migrateSchema : globalDefault;
    }
}
