package io.github.khopland.varde.spring;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import io.github.khopland.varde.ratelimit.RateLimitAdmin;
import io.github.khopland.varde.ratelimit.RateLimitOverride;

import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpHeaders;

/**
 * Resolves the RFC 9110 {@code If-Match} and {@code If-None-Match} headers of rate-limit writes into the revision
 * a write must find. Rate-limit entity-tags are the decimal revision in quotes; weak tags never match a write.
 */
final class RateLimitPreconditions {

    private final RateLimitAdmin admin;

    RateLimitPreconditions(RateLimitAdmin admin) {
        this.admin = admin;
    }

    /** Whether an {@code If-None-Match} header of a read lists {@code revision} (weak comparison) or is {@code *}. */
    static boolean ifNoneMatches(String header, long revision) {
        return parse(header, HttpHeaders.IF_NONE_MATCH).matchesWeak(revision);
    }

    /**
     * The revision a write must find, from its {@code If-Match} header and the body's {@code expectedRevision}:
     * {@code *} means the current revision, and a list of revisions must include the current one.
     */
    Long ifMatchRevision(String topic, String header, @Nullable Long expectedRevision) {
        ParsedIfHeader parsed = parse(header, HttpHeaders.IF_MATCH);
        if (parsed.wildcard()) {
            if (expectedRevision != null && expectedRevision == 0L) {
                throw new IllegalArgumentException("If-Match: * conflicts with expectedRevision=0");
            }
            if (expectedRevision != null) {
                return expectedRevision;
            }
            return admin.get(topic)
                .map(RateLimitOverride::revision)
                .orElseThrow(() -> new VardeAdminController.PreconditionFailedException(
                    "No rate limit override exists for topic '" + topic + "'"));
        }
        Set<Long> strongRevisions = parsed.strongPositiveRevisions();
        if (strongRevisions.isEmpty()) {
            throw new VardeAdminController.PreconditionFailedException("If-Match header does not match any valid rate limit revision");
        }
        if (strongRevisions.size() == 1) {
            long rev = strongRevisions.iterator().next();
            if (expectedRevision != null && !expectedRevision.equals(rev)) {
                throw new IllegalArgumentException("If-Match header conflicts with expectedRevision");
            }
            return rev;
        }
        if (expectedRevision != null && !strongRevisions.contains(expectedRevision)) {
            throw new IllegalArgumentException("If-Match header conflicts with expectedRevision");
        }
        Optional<RateLimitOverride> current = admin.get(topic);
        if (current.isEmpty() || !strongRevisions.contains(current.get().revision())) {
            throw new VardeAdminController.PreconditionFailedException("Rate limit revision does not match If-Match header");
        }
        long currentRev = current.get().revision();
        if (expectedRevision != null && !expectedRevision.equals(currentRev)) {
            throw new VardeAdminController.PreconditionFailedException("Rate limit revision does not match expectedRevision");
        }
        return currentRev;
    }

    /**
     * The revision a write must find, from its {@code If-None-Match} header: {@code *} means no override may exist
     * yet (revision 0), and a write fails when the current revision is listed.
     */
    @Nullable Long ifNoneMatchRevision(String topic, String header, @Nullable Long expectedRevision) {
        ParsedIfHeader parsed = parse(header, HttpHeaders.IF_NONE_MATCH);
        if (parsed.wildcard()) {
            if (expectedRevision != null && expectedRevision != 0L) {
                throw new IllegalArgumentException("If-None-Match: * conflicts with expectedRevision=" + expectedRevision);
            }
            return 0L;
        }
        Optional<RateLimitOverride> current = admin.get(topic);
        if (current.isPresent() && parsed.matchesWeak(current.get().revision())) {
            throw new VardeAdminController.PreconditionFailedException(
                "Rate limit revision " + current.get().revision() + " matched If-None-Match");
        }
        return expectedRevision;
    }

    private static ParsedIfHeader parse(String raw, String headerName) {
        String trimmed = raw.trim();
        if (trimmed.equals("*")) {
            return new ParsedIfHeader(true, List.of());
        }
        List<EntityTag> tags = new ArrayList<>();
        int i = 0;
        int len = trimmed.length();
        while (i < len) {
            while (i < len && (trimmed.charAt(i) == ' ' || trimmed.charAt(i) == '\t')) {
                i++;
            }
            if (i >= len) {
                throw new IllegalArgumentException("Invalid " + headerName + " header");
            }
            boolean weak = false;
            if (trimmed.startsWith("W/", i)) {
                weak = true;
                i += 2;
            }
            if (i >= len || trimmed.charAt(i) != '"') {
                throw new IllegalArgumentException("Invalid " + headerName + " header: expected quoted entity-tag");
            }
            int close = trimmed.indexOf('"', i + 1);
            if (close < 0) {
                throw new IllegalArgumentException("Invalid " + headerName + " header: unterminated entity-tag");
            }
            String value = trimmed.substring(i + 1, close);
            tags.add(new EntityTag(weak, value));
            i = close + 1;
            while (i < len && (trimmed.charAt(i) == ' ' || trimmed.charAt(i) == '\t')) {
                i++;
            }
            if (i < len) {
                if (trimmed.charAt(i) != ',') {
                    throw new IllegalArgumentException("Invalid " + headerName + " header: expected ',' between entity-tags");
                }
                i++;
                if (i >= len) {
                    throw new IllegalArgumentException("Invalid " + headerName + " header: trailing ','");
                }
            }
        }
        if (tags.isEmpty()) {
            throw new IllegalArgumentException("Invalid " + headerName + " header");
        }
        return new ParsedIfHeader(false, tags);
    }

    private record EntityTag(boolean weak, String value) {
        @Nullable Long strongPositiveRevision() {
            if (weak || value.isEmpty()) {
                return null;
            }
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                if (c < '0' || c > '9') {
                    return null;
                }
            }
            try {
                long rev = Long.parseLong(value);
                return rev >= 1 ? rev : null;
            } catch (NumberFormatException e) {
                return null;
            }
        }
    }

    private record ParsedIfHeader(boolean wildcard, List<EntityTag> tags) {
        boolean matchesWeak(long revision) {
            if (wildcard) {
                return true;
            }
            String rev = Long.toString(revision);
            for (EntityTag tag : tags) {
                if (tag.value().equals(rev)) {
                    return true;
                }
            }
            return false;
        }

        Set<Long> strongPositiveRevisions() {
            Set<Long> out = new LinkedHashSet<>();
            for (EntityTag tag : tags) {
                Long rev = tag.strongPositiveRevision();
                if (rev != null) {
                    out.add(rev);
                }
            }
            return out;
        }
    }
}
