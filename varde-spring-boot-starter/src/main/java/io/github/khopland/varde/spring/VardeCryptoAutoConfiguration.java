package io.github.khopland.varde.spring;

import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.sql.DataSource;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.crypto.EncryptedTopicSpec;
import io.github.khopland.varde.crypto.KeyProvider;
import io.github.khopland.varde.crypto.KeyWrapper;
import io.github.khopland.varde.crypto.PostgresKeyStore;
import io.github.khopland.varde.crypto.VardeCrypto;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionMessage;
import org.springframework.boot.autoconfigure.condition.ConditionOutcome;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.SpringBootCondition;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.core.type.AnnotatedTypeMetadata;

/**
 * Auto-configures {@link VardeCrypto} when {@code varde-crypto} is on the classpath. Each bean
 * backs off when the application defines its own:
 * <ul>
 *   <li>{@link KeyWrapper}: AES-256-GCM over the {@code varde.crypto.keks}, created only when
 *       they are set. Define a {@link KeyWrapper} bean instead to keep KEKs in a KMS or Vault.</li>
 *   <li>{@link PostgresKeyStore} (the {@link KeyProvider}): built from the {@link KeyWrapper},
 *       the {@link DataSource} and {@code varde.crypto.subject-hash-key}, creating
 *       {@code varde.crypto_key} unless migration is off.</li>
 *   <li>{@link VardeCrypto}: built from the {@link KeyProvider} and every {@link PayloadCodecs} bean,
 *       followed by the built-in {@code String}/{@code byte[]}/{@code Void} codecs.</li>
 * </ul>
 * With no KEKs, no {@link KeyWrapper} and no {@link KeyProvider}, nothing is created.
 */
@AutoConfiguration(
    after = VardeAutoConfiguration.class,
    afterName = "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration"
)
@ConditionalOnClass(VardeCrypto.class)
@ConditionalOnProperty(name = {"varde.enabled", "varde.crypto.enabled"}, havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties({VardeProperties.class, VardeCryptoProperties.class})
public class VardeCryptoAutoConfiguration {

    private static final int KEK_BYTES = 32;
    private static final int MIN_SUBJECT_HASH_KEY_BYTES = 32;

    @Bean
    @ConditionalOnMissingBean
    @Conditional(KeksConfigured.class)
    public KeyWrapper vardeKeyWrapper(VardeCryptoProperties properties) {
        Map<String, byte[]> keks = new LinkedHashMap<>();
        properties.getKeks().forEach((id, encoded) -> {
            byte[] kek = decode("varde.crypto.keks." + id, encoded);
            if (kek.length != KEK_BYTES) {
                throw new IllegalStateException(
                    "varde.crypto.keks." + id + " must be " + KEK_BYTES + " bytes once base64-decoded, not " + kek.length);
            }
            keks.put(id, kek);
        });
        String activeKekId = properties.getActiveKekId();
        if (activeKekId == null || activeKekId.isBlank()) {
            if (keks.size() != 1) {
                throw new IllegalStateException(
                    "varde.crypto.active-kek-id is required when more than one KEK is configured " + keks.keySet());
            }
            activeKekId = keks.keySet().iterator().next();
        } else if (!keks.containsKey(activeKekId)) {
            throw new IllegalStateException(
                "varde.crypto.active-kek-id '" + activeKekId + "' is not one of varde.crypto.keks " + keks.keySet());
        }
        return KeyWrapper.aesGcm(activeKekId, keks);
    }

    @Bean
    @ConditionalOnMissingBean(KeyProvider.class)
    @ConditionalOnBean({KeyWrapper.class, DataSource.class})
    public PostgresKeyStore vardeKeyStore(
        BeanFactory beanFactory,
        @VardeDataSource ObjectProvider<DataSource> qualifiedDataSource,
        ObjectProvider<DataSource> defaultDataSource,
        KeyWrapper keyWrapper,
        VardeCryptoProperties crypto,
        VardeProperties varde
    ) {
        DataSource dataSource = VardeDataSources.resolve(beanFactory, varde, qualifiedDataSource, defaultDataSource);
        String encoded = crypto.getSubjectHashKey();
        if (encoded == null || encoded.isBlank()) {
            throw new IllegalStateException("varde.crypto.subject-hash-key is required to store subject keys in Postgres "
                + "(base64 of at least " + MIN_SUBJECT_HASH_KEY_BYTES + " random bytes, kept as secret as the KEKs)");
        }
        byte[] subjectHashKey = decode("varde.crypto.subject-hash-key", encoded);
        if (subjectHashKey.length < MIN_SUBJECT_HASH_KEY_BYTES) {
            throw new IllegalStateException("varde.crypto.subject-hash-key must be at least " + MIN_SUBJECT_HASH_KEY_BYTES
                + " bytes once base64-decoded, not " + subjectHashKey.length);
        }
        if (crypto.resolveMigrateSchema(varde.isMigrateSchema())) {
            PostgresKeyStore.migrate(dataSource, varde.getSchema());
        }
        return new PostgresKeyStore(dataSource, keyWrapper, subjectHashKey, varde.getSchema());
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean(KeyProvider.class)
    public VardeCrypto vardeCrypto(
        KeyProvider keyProvider,
        ObjectProvider<PayloadCodecs> codecProviders,
        VardeCryptoProperties crypto
    ) {
        // VardeCrypto appends PayloadCodecs.builtIn() itself, so String, byte[] and Void always resolve
        PayloadCodecs codecs = PayloadCodecs.chain(codecProviders.orderedStream().toList());
        return new VardeCrypto(keyProvider, codecs, crypto.getOnShredded());
    }

    /**
     * Registers opt-in {@link EncryptedTopicSpec} handler beans on {@code Varde} via
     * {@link VardeCrypto#wrap(EncryptedTopicSpec)}, failing fast if an encrypted handler bean is
     * present without a configured {@link VardeCrypto} bean.
     */
    @Bean
    public VardeTopicHandlerRegistrar vardeEncryptedTopicHandlerRegistrar(ObjectProvider<VardeCrypto> cryptoProvider) {
        return (varde, spec) -> {
            if (!(spec instanceof EncryptedTopicSpec<?> encrypted)) {
                return false;
            }
            VardeCrypto crypto = cryptoProvider.getIfAvailable();
            if (crypto == null) {
                throw new IllegalStateException(
                    "EncryptedTopicHandler bean " + spec.getClass().getName()
                        + " requires a VardeCrypto bean (configure varde.crypto.keks / KeyProvider)");
            }
            varde.registerInternal(crypto.wrap(encrypted));
            return true;
        };
    }

    /** Names the property only: the message never carries the secret or the decoder's view of it. */
    @SuppressWarnings("UnusedException")
    private static byte[] decode(String property, String encoded) {
        try {
            return Base64.getDecoder().decode(encoded.strip());
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(property + " is not valid base64");
        }
    }

    /** Matches when at least one {@code varde.crypto.keks.<id>} is set. */
    static final class KeksConfigured extends SpringBootCondition {

        @Override
        public ConditionOutcome getMatchOutcome(ConditionContext context, AnnotatedTypeMetadata metadata) {
            ConditionMessage.Builder message = ConditionMessage.forCondition("Varde crypto KEKs");
            @Nullable Map<String, String> keks = Binder.get(context.getEnvironment())
                .bind("varde.crypto.keks", Bindable.mapOf(String.class, String.class))
                .orElse(null);
            return keks == null || keks.isEmpty()
                ? ConditionOutcome.noMatch(message.didNotFind("property").items("varde.crypto.keks"))
                : ConditionOutcome.match(message.found("property").items("varde.crypto.keks"));
        }
    }
}
