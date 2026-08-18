package com.company.paimon.gateway.job;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@RestController
@RequestMapping("/api/queries")
public final class QueryController {

    private final QuerySubmissionService submissions;
    private final TrustedRequestContextResolver contexts;

    public QueryController(QuerySubmissionService submissions, TrustedRequestContextResolver contexts) {
        this.submissions = Objects.requireNonNull(submissions, "submissions");
        this.contexts = Objects.requireNonNull(contexts, "contexts");
    }

    @PostMapping
    public ResponseEntity<Map<String, UUID>> submit(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @RequestBody SubmitQueryRequest request) {
        TrustedRequestContext context = contexts.resolve()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.FORBIDDEN, "Trusted request context is required"));
        QueryJob job = submissions.submit(new QuerySubmission(
                context.tenantId(), context.requesterId(), request.intent(), request.policySnapshot(), idempotencyKey,
                request.catalog(), request.schema(), request.sql(), request.exportFormat()));
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("queryId", job.queryId()));
    }

    public record SubmitQueryRequest(
            String intent, String policySnapshot, String catalog, String schema, String sql, String exportFormat) {
    }
}
