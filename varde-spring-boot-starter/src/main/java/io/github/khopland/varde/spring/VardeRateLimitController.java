package io.github.khopland.varde.spring;

import java.security.Principal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import io.github.khopland.varde.ratelimit.RateLimitAdmin;
import io.github.khopland.varde.ratelimit.RateLimitConflictException;
import io.github.khopland.varde.ratelimit.RateLimitOverride;

import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

/**
 * Spring MVC REST controller for {@link RateLimitAdmin}, active when {@code varde-ratelimit} is on the classpath
 * and {@code varde.admin.enabled=true}.
 */
@RestController
@RequestMapping("${varde.admin.path:/varde/admin}")
public class VardeRateLimitController {

    private final RateLimitAdmin rateLimits;
    private final RateLimitPreconditions preconditions;

    public VardeRateLimitController(RateLimitAdmin rateLimits) {
        this.rateLimits = Objects.requireNonNull(rateLimits, "rateLimits");
        this.preconditions = new RateLimitPreconditions(rateLimits);
    }

    @GetMapping("/rate-limits")
    public List<RateLimitOverride> rateLimits() {
        return rateLimits.list();
    }

    @GetMapping("/rate-limits/{topic}")
    public ResponseEntity<RateLimitOverride> rateLimit(
        @PathVariable String topic,
        @RequestHeader(value = HttpHeaders.IF_NONE_MATCH, required = false) @Nullable String ifNoneMatch
    ) {
        Optional<RateLimitOverride> found = rateLimits.get(topic);
        if (found.isEmpty()) {
            return ResponseEntity.notFound().build();
        }
        RateLimitOverride override = found.get();
        String etag = formatEtag(override.revision());
        if (ifNoneMatch != null && !ifNoneMatch.isBlank()) {
            if (RateLimitPreconditions.ifNoneMatches(ifNoneMatch, override.revision())) {
                return ResponseEntity.status(HttpStatus.NOT_MODIFIED).eTag(etag).build();
            }
        }
        return ResponseEntity.ok().eTag(etag).body(override);
    }

    @PutMapping("/rate-limits/{topic}")
    public ResponseEntity<RateLimitOverride> setRateLimit(
        @PathVariable String topic,
        @RequestHeader(value = HttpHeaders.IF_MATCH, required = false) @Nullable String ifMatch,
        @RequestHeader(value = HttpHeaders.IF_NONE_MATCH, required = false) @Nullable String ifNoneMatch,
        @RequestBody RateLimitRequest body
    ) {
        if (body == null || body.per() == null) {
            throw new IllegalArgumentException("per is required");
        }
        String ifMatchHeader = (ifMatch != null && !ifMatch.isBlank()) ? ifMatch : null;
        String ifNoneMatchHeader = (ifNoneMatch != null && !ifNoneMatch.isBlank()) ? ifNoneMatch : null;
        if (ifMatchHeader != null && ifNoneMatchHeader != null) {
            throw new IllegalArgumentException("Cannot specify both If-Match and If-None-Match");
        }
        Long expectedRevision = body.expectedRevision();
        if (ifMatchHeader != null) {
            expectedRevision = preconditions.ifMatchRevision(topic, ifMatchHeader, expectedRevision);
        } else if (ifNoneMatchHeader != null) {
            expectedRevision = preconditions.ifNoneMatchRevision(topic, ifNoneMatchHeader, expectedRevision);
        }
        int burst = body.burst() != null ? body.burst() : body.permits();
        String updatedBy = body.updatedBy() != null ? body.updatedBy() : callerName();
        try {
            RateLimitOverride saved = rateLimits.set(topic, body.permits(), body.per(), burst, updatedBy, expectedRevision);
            return ResponseEntity.ok().eTag(formatEtag(saved.revision())).body(saved);
        } catch (RateLimitConflictException ex) {
            if (ifMatchHeader != null || ifNoneMatchHeader != null) {
                throw new VardeAdminController.PreconditionFailedException(
                    ex.getMessage() != null ? ex.getMessage() : "Rate limit precondition failed");
            }
            throw ex;
        }
    }

    @DeleteMapping("/rate-limits/{topic}")
    public Map<String, Boolean> clearRateLimit(
        @PathVariable String topic,
        @RequestHeader(value = HttpHeaders.IF_MATCH, required = false) @Nullable String ifMatch,
        @RequestParam(required = false) @Nullable Long expectedRevision
    ) {
        String ifMatchHeader = (ifMatch != null && !ifMatch.isBlank()) ? ifMatch : null;
        Long effectiveRevision = ifMatchHeader != null
            ? preconditions.ifMatchRevision(topic, ifMatchHeader, expectedRevision)
            : expectedRevision;
        try {
            boolean cleared = rateLimits.clear(topic, effectiveRevision);
            if (ifMatchHeader != null && !cleared) {
                throw new VardeAdminController.PreconditionFailedException("No rate limit override exists for topic '" + topic + "'");
            }
            return Map.of("cleared", cleared);
        } catch (RateLimitConflictException ex) {
            if (ifMatchHeader != null) {
                throw new VardeAdminController.PreconditionFailedException(
                    ex.getMessage() != null ? ex.getMessage() : "Rate limit precondition failed");
            }
            throw ex;
        }
    }

    @ExceptionHandler(VardeAdminController.PreconditionFailedException.class)
    ResponseEntity<Map<String, String>> handlePreconditionFailed(VardeAdminController.PreconditionFailedException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Precondition failed";
        return ResponseEntity.status(HttpStatus.PRECONDITION_FAILED).body(Map.of("error", message));
    }

    @ExceptionHandler(RateLimitConflictException.class)
    public ResponseEntity<Map<String, String>> handleRateLimitConflict(RateLimitConflictException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Rate limit revision conflict";
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", message));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> handleBadRequest(IllegalArgumentException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Invalid request";
        return ResponseEntity.badRequest().body(Map.of("error", message));
    }

    private static @Nullable String callerName() {
        Principal user = RequestContextHolder.getRequestAttributes() instanceof ServletRequestAttributes attributes
            ? attributes.getRequest().getUserPrincipal() : null;
        return user == null || user.getName() == null || user.getName().isBlank() ? null : user.getName();
    }

    private static String formatEtag(long revision) {
        return "\"" + revision + "\"";
    }

    public record RateLimitRequest(
        int permits,
        @Nullable Duration per,
        @Nullable Integer burst,
        @Nullable String updatedBy,
        @Nullable Long expectedRevision
    ) {
        public RateLimitRequest(int permits, @Nullable Duration per, @Nullable Integer burst) {
            this(permits, per, burst, null, null);
        }
    }
}
