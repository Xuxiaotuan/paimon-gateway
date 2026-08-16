package com.company.paimon.gateway.job;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@RestController
@RequestMapping("/api/queries")
public final class QueryController {

    private final QuerySubmissionService submissions;

    public QueryController(QuerySubmissionService submissions) {
        this.submissions = Objects.requireNonNull(submissions, "submissions");
    }

    @PostMapping
    public ResponseEntity<Map<String, UUID>> submit(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @RequestBody SubmitQueryRequest request) {
        QueryJob job = submissions.submit(new QuerySubmission(
                request.tenantId(), request.requesterId(), request.intent(), request.policySnapshot(), idempotencyKey));
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("queryId", job.queryId()));
    }

    public record SubmitQueryRequest(String tenantId, String requesterId, String intent, String policySnapshot) {
    }
}
