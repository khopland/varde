package io.github.khopland.varde;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;

/**
 * Scrubs PII and credentials when exporting a {@link ReproBundle}.
 *
 * <p>The {@link #defaults()} redactor masks common sensitive headers (such as {@code Authorization} and {@code Cookie}),
 * JSON fields whose names suggest secrets or PII (such as {@code password}, {@code token}, {@code email}, {@code ssn},
 * {@code cardNumber}), and string values matching JWTs or Bearer tokens. Masking is type-preserving ({@code "[REDACTED]"}
 * for strings, {@code 0} for numbers) so typed Java records still deserialize during local replay.
 *
 * <p>For workflows that compare identifiers across steps, use {@link Builder#pseudonymize(String)} so identical values
 * map to the same deterministic token ({@code "redacted-<8 hex chars>"}).
 */
public interface ReproRedactor {

    /** Performs no redaction. Use only when exporting explicitly unredacted bundles in a trusted environment. */
    ReproRedactor NONE = new ReproRedactor() {
        @Override
        public String profile() {
            return "none";
        }

        @Override
        public ReproJson.Value redactValue(String rootPath, ReproJson.Value value, List<String> redactedPaths) {
            return value;
        }

        @Override
        public Map<String, String> redactHeaders(String rootPath, Map<String, String> headers, List<String> redactedPaths) {
            return headers;
        }

        @Override
        public String redactLogMessage(String path, String message, List<String> redactedPaths) {
            return message;
        }
    };

    /** Name of the redaction profile recorded in the exported bundle. */
    String profile();

    /** Redacts a JSON value tree, appending each redacted JSON path to {@code redactedPaths}. */
    ReproJson.Value redactValue(String rootPath, ReproJson.Value value, List<String> redactedPaths);

    /** Redacts task headers, appending each redacted path to {@code redactedPaths}. */
    Map<String, String> redactHeaders(String rootPath, Map<String, String> headers, List<String> redactedPaths);

    /**
     * Redacts the message of a line that a failed attempt logged, see {@link FailureLogs}. Masks all of it unless a redactor
     * says otherwise, because nothing tells what is in free text. Time, level and logger stay.
     */
    default String redactLogMessage(String path, String message, List<String> redactedPaths) {
        redactedPaths.add(path);
        return DefaultRedactor.REDACTED;
    }

    /** Default redactor scrubbing common credentials and PII fields while preserving JSON types. */
    static ReproRedactor defaults() {
        return DefaultRedactor.DEFAULT;
    }

    /** Starts a custom redactor pre-populated with the default rules. */
    static Builder builder() {
        return new Builder();
    }

    /** Builder for a configurable {@link ReproRedactor}. */
    final class Builder {
        private String profile = "custom";
        private final Set<String> sensitiveHeaders = new LinkedHashSet<>(DefaultRedactor.DEFAULT_HEADERS);
        private final List<Pattern> sensitiveKeyPatterns = new ArrayList<>(DefaultRedactor.DEFAULT_KEY_PATTERNS);
        private final List<Pattern> sensitiveValuePatterns = new ArrayList<>(DefaultRedactor.DEFAULT_VALUE_PATTERNS);
        private @Nullable String pseudonymizeSalt;
        private @Nullable UnaryOperator<String> logMessages;

        private Builder() {}

        public Builder profile(String profile) {
            this.profile = Checks.notBlank(profile, "profile");
            return this;
        }

        public Builder clearDefaultRules() {
            sensitiveHeaders.clear();
            sensitiveKeyPatterns.clear();
            sensitiveValuePatterns.clear();
            return this;
        }

        /** Adds a case-insensitive header name to redact. */
        public Builder sensitiveHeader(String headerName) {
            sensitiveHeaders.add(Checks.notBlank(headerName, "headerName").toLowerCase(Locale.ROOT));
            return this;
        }

        /** Adds a regex matched against JSON object field names (case-insensitive recommended). */
        public Builder sensitiveKeyPattern(Pattern pattern) {
            sensitiveKeyPatterns.add(Objects.requireNonNull(pattern, "pattern"));
            return this;
        }

        /** Adds a regex matched against JSON string values. */
        public Builder sensitiveValuePattern(Pattern pattern) {
            sensitiveValuePatterns.add(Objects.requireNonNull(pattern, "pattern"));
            return this;
        }

        /**
         * Replaces redacted strings with a deterministic SHA-256 token ({@code "redacted-<8 hex>"}) using {@code salt},
         * keeping cross-step equality checks working during local replay.
         */
        public Builder pseudonymize(String salt) {
            this.pseudonymizeSalt = Checks.notBlank(salt, "salt");
            return this;
        }

        /**
         * Keeps the messages of log lines, as {@code redactor} returns them. Without this they are masked as a whole. Use
         * {@link FailureLogs#maskSecrets} to mask only credentials, or {@code message -> message} for what is stored.
         */
        public Builder logMessages(UnaryOperator<String> redactor) {
            this.logMessages = Objects.requireNonNull(redactor, "redactor");
            return this;
        }

        public ReproRedactor build() {
            return new DefaultRedactor(profile, Set.copyOf(sensitiveHeaders), List.copyOf(sensitiveKeyPatterns),
                List.copyOf(sensitiveValuePatterns), pseudonymizeSalt, logMessages);
        }
    }

    /** Built-in pattern-based redactor. */
    final class DefaultRedactor implements ReproRedactor {

        static final String REDACTED = "[REDACTED]";

        static final Set<String> DEFAULT_HEADERS = Set.of(
            "authorization", "proxy-authorization", "cookie", "set-cookie",
            "x-api-key", "api-key", "x-auth-token", "x-access-token"
        );

        static final List<Pattern> DEFAULT_KEY_PATTERNS = List.of(
            Pattern.compile("(?i).*(password|passwd|secret|token|apikey|api_key|private_?key|access_?key).*"),
            Pattern.compile("(?i).*(ssn|social_?security|credit_?card|card_?number|cvv|cvc|iban|bic|routing_?number|account_?number).*"),
            Pattern.compile("(?i)(^|[_.-])(email|e_?mail|phone|mobile|dob|date_?of_?birth|birth_?date)($|[_.-])")
        );

        static final List<Pattern> DEFAULT_VALUE_PATTERNS = List.of(
            // Bearer tokens
            Pattern.compile("(?i)^Bearer\\s+\\S+$"),
            // JWTs (header.payload.signature)
            Pattern.compile("^eyJ[A-Za-z0-9_-]{8,}\\.eyJ[A-Za-z0-9_-]{8,}\\.[A-Za-z0-9_-]{8,}$")
        );

        static final DefaultRedactor DEFAULT = new DefaultRedactor(
            "default", DEFAULT_HEADERS, DEFAULT_KEY_PATTERNS, DEFAULT_VALUE_PATTERNS, null, null
        );

        private final String profile;
        private final Set<String> sensitiveHeaders;
        private final List<Pattern> sensitiveKeyPatterns;
        private final List<Pattern> sensitiveValuePatterns;
        private final @Nullable String pseudonymizeSalt;
        private final @Nullable UnaryOperator<String> logMessages;

        DefaultRedactor(
            String profile,
            Set<String> sensitiveHeaders,
            List<Pattern> sensitiveKeyPatterns,
            List<Pattern> sensitiveValuePatterns,
            @Nullable String pseudonymizeSalt,
            @Nullable UnaryOperator<String> logMessages
        ) {
            this.profile = profile;
            this.sensitiveHeaders = sensitiveHeaders;
            this.sensitiveKeyPatterns = sensitiveKeyPatterns;
            this.sensitiveValuePatterns = sensitiveValuePatterns;
            this.pseudonymizeSalt = pseudonymizeSalt;
            this.logMessages = logMessages;
        }

        @Override
        public String redactLogMessage(String path, String message, List<String> redactedPaths) {
            String kept = logMessages != null ? logMessages.apply(message) : REDACTED;
            if (!kept.equals(message)) {
                redactedPaths.add(path);
            }
            return kept;
        }

        @Override
        public String profile() {
            return profile;
        }

        @Override
        public ReproJson.Value redactValue(String rootPath, ReproJson.Value value, List<String> redactedPaths) {
            return walk(rootPath, null, value, redactedPaths);
        }

        @Override
        public Map<String, String> redactHeaders(String rootPath, Map<String, String> headers, List<String> redactedPaths) {
            if (headers.isEmpty()) {
                return Map.of();
            }
            Map<String, String> out = new LinkedHashMap<>(headers.size());
            headers.forEach((k, v) -> {
                boolean sensitive = sensitiveHeaders.contains(k.toLowerCase(Locale.ROOT))
                    || matchesKey(k)
                    || matchesValue(v);
                if (sensitive) {
                    redactedPaths.add(rootPath + "." + k);
                    out.put(k, maskString(v));
                } else {
                    out.put(k, v);
                }
            });
            return Collections.unmodifiableMap(out);
        }

        private ReproJson.Value walk(String path, @Nullable String fieldName, ReproJson.Value value, List<String> redactedPaths) {
            if (fieldName != null && matchesKey(fieldName)) {
                return maskMatched(path, value, redactedPaths);
            }
            return switch (value) {
                case ReproJson.Obj obj -> {
                    Map<String, ReproJson.Value> next = new LinkedHashMap<>(obj.fields().size());
                    obj.fields().forEach((k, v) -> next.put(k, walk(path + "." + k, k, v, redactedPaths)));
                    yield new ReproJson.Obj(next);
                }
                case ReproJson.Arr arr -> {
                    List<ReproJson.Value> next = new ArrayList<>(arr.items().size());
                    for (int i = 0; i < arr.items().size(); i++) {
                        next.add(walk(path + "[" + i + "]", null, arr.items().get(i), redactedPaths));
                    }
                    yield new ReproJson.Arr(next);
                }
                case ReproJson.Str str -> {
                    if (matchesValue(str.value())) {
                        redactedPaths.add(path);
                        yield new ReproJson.Str(maskString(str.value()));
                    }
                    yield str;
                }
                case ReproJson.Num _, ReproJson.Bool _, ReproJson.Null _ -> value;
            };
        }

        private ReproJson.Value maskMatched(String path, ReproJson.Value value, List<String> redactedPaths) {
            return switch (value) {
                case ReproJson.Null _ -> value;
                case ReproJson.Str s -> {
                    redactedPaths.add(path);
                    yield new ReproJson.Str(maskString(s.value()));
                }
                case ReproJson.Num _ -> {
                    redactedPaths.add(path);
                    yield ReproJson.Num.of(0);
                }
                case ReproJson.Bool _ -> {
                    redactedPaths.add(path);
                    yield ReproJson.Bool.FALSE;
                }
                case ReproJson.Arr arr -> {
                    List<ReproJson.Value> masked = new ArrayList<>(arr.items().size());
                    for (int i = 0; i < arr.items().size(); i++) {
                        masked.add(maskMatched(path + "[" + i + "]", arr.items().get(i), redactedPaths));
                    }
                    yield new ReproJson.Arr(masked);
                }
                case ReproJson.Obj obj -> {
                    Map<String, ReproJson.Value> masked = new LinkedHashMap<>(obj.fields().size());
                    obj.fields().forEach((k, v) -> masked.put(k, maskMatched(path + "." + k, v, redactedPaths)));
                    yield new ReproJson.Obj(masked);
                }
            };
        }

        private boolean matchesKey(String key) {
            for (Pattern p : sensitiveKeyPatterns) {
                if (p.matcher(key).matches()) {
                    return true;
                }
            }
            return false;
        }

        private boolean matchesValue(String value) {
            for (Pattern p : sensitiveValuePatterns) {
                if (p.matcher(value).matches()) {
                    return true;
                }
            }
            return false;
        }

        private String maskString(String original) {
            if (pseudonymizeSalt == null) {
                return REDACTED;
            }
            try {
                MessageDigest md = MessageDigest.getInstance("SHA-256");
                md.update(pseudonymizeSalt.getBytes(StandardCharsets.UTF_8));
                md.update((byte) ':');
                md.update(original.getBytes(StandardCharsets.UTF_8));
                byte[] digest = md.digest();
                return "redacted-" + HexFormat.of().formatHex(digest, 0, 4);
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("SHA-256 unavailable", e);
            }
        }
    }
}
