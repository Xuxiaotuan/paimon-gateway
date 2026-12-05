package com.company.paimon.gateway.audit;

import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.job.TrustedRequestContextResolver;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;

@RestController
@RequestMapping("/api/audit")
public final class AuditController {

    private final QueryAuditService audit;
    private final TrustedRequestContextResolver contexts;

    public AuditController(QueryAuditService audit, TrustedRequestContextResolver contexts) {
        this.audit = Objects.requireNonNull(audit, "audit");
        this.contexts = Objects.requireNonNull(contexts, "contexts");
    }

    @GetMapping
    public List<QueryAuditService.AuditEvent> find(
            @RequestParam(required = false) String eventType,
            @RequestParam(required = false) UUID queryId,
            @RequestParam(defaultValue = "100") int limit) {
        try {
            TrustedRequestContext context = contexts.resolve().orElseThrow(() ->
                    new ResponseStatusException(HttpStatus.FORBIDDEN, "Trusted request context is required"));
            return audit.find(context.tenantId(), parseEventType(eventType), queryId, limit);
        } catch (IllegalArgumentException exception) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, exception.getMessage(), exception);
        }
    }

    private static QueryAuditService.EventType parseEventType(String eventType) {
        if (eventType == null || eventType.isBlank()) {
            return null;
        }
        return QueryAuditService.EventType.valueOf(eventType.toUpperCase(Locale.ROOT));
    }
}
