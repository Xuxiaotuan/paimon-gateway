package com.company.paimon.gateway.job;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.policy.TablePolicy;
import com.company.paimon.gateway.policy.TablePolicyService;
import com.company.paimon.gateway.sql.QueryIntent;
import com.company.paimon.gateway.sql.SqlAnalysis;
import com.company.paimon.gateway.sql.SqlAnalyzer;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@RestController
@RequestMapping("/api/queries")
public final class QueryController {

    private final QuerySubmissionService submissions;
    private final TrustedRequestContextResolver contexts;
    private final TablePolicyService policies;
    private final SqlAnalyzer sqlAnalyzer;
    private final QueryAuditService audit;

    public QueryController(
            QuerySubmissionService submissions,
            TrustedRequestContextResolver contexts,
            TablePolicyService policies,
            SqlAnalyzer sqlAnalyzer,
            QueryAuditService audit) {
        this.submissions = Objects.requireNonNull(submissions, "submissions");
        this.contexts = Objects.requireNonNull(contexts, "contexts");
        this.policies = Objects.requireNonNull(policies, "policies");
        this.sqlAnalyzer = Objects.requireNonNull(sqlAnalyzer, "sqlAnalyzer");
        this.audit = Objects.requireNonNull(audit, "audit");
    }

    @PostMapping
    public ResponseEntity<Map<String, UUID>> submit(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @RequestBody SubmitQueryRequest request) {
        TrustedRequestContext context = contexts.resolve()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.FORBIDDEN, "Trusted request context is required"));
        validateRequest(request);
        QueryIntent intent;
        try {
            intent = QueryIntent.valueOf(request.intent().trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException exception) {
            audit.recordRejected(context, request.sql(), "MALFORMED_INTENT");
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Query intent is invalid", exception);
        }
        if (intent == QueryIntent.RUNTIME_METADATA) {
            audit.recordRejected(context, request.sql(), "MALFORMED_INTENT");
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST, "Runtime metadata intent is server-only");
        }

        List<TablePolicyService.VersionedPolicy> currentPolicies = policies.current(context.tenantId());
        SqlAnalysis analysis = sqlAnalyzer.analyze(
                request.sql(),
                intent,
                analysisPolicies(currentPolicies, request.catalog(), request.schema()));
        if (!analysis.allowed()) {
            boolean policyDenied = !analysis.referencedTables().isEmpty();
            audit.recordRejected(context, request.sql(), policyDenied ? "POLICY_DENIED" : "MALFORMED_SQL");
            throw new ResponseStatusException(
                    policyDenied ? HttpStatus.FORBIDDEN : HttpStatus.BAD_REQUEST,
                    String.join("; ", analysis.rejectionReasons()));
        }

        try {
            QueryJob job = submissions.submit(new QuerySubmission(
                    context.tenantId(),
                    context.requesterId(),
                    intent.name(),
                    policies.snapshot(context, currentPolicies),
                    idempotencyKey,
                    request.catalog(),
                    request.schema(),
                    analysis.rewrittenSql(),
                    request.exportFormat(),
                    request.sql(),
                    null,
                    null,
                    request.snapshot()));
            return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("queryId", job.queryId()));
        } catch (QuerySubmissionConflictException exception) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, exception.getMessage(), exception);
        } catch (IllegalArgumentException exception) {
            audit.recordRejected(context, request.sql(), "MALFORMED_REQUEST");
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, exception.getMessage(), exception);
        }
    }

    public record SubmitQueryRequest(
            String intent, String catalog, String schema, String sql, String exportFormat, Long snapshot) {
        public SubmitQueryRequest(String intent, String catalog, String schema, String sql, String exportFormat) {
            this(intent, catalog, schema, sql, exportFormat, null);
        }
    }

    private static void validateRequest(SubmitQueryRequest request) {
        if (request == null
                || isBlank(request.intent())
                || isBlank(request.catalog())
                || isBlank(request.schema())
                || isBlank(request.sql())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Query request is malformed");
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private static List<TablePolicy> analysisPolicies(
            List<TablePolicyService.VersionedPolicy> policies,
            String catalog,
            String schema) {
        List<TablePolicy> analysisPolicies = new ArrayList<>();
        for (TablePolicyService.VersionedPolicy policy : policies) {
            analysisPolicies.add(tablePolicy(policy, policy.qualifiedTable()));
            String[] segments = policy.qualifiedTable().split("\\.", -1);
            if (segments.length == 3
                    && segments[0].equalsIgnoreCase(catalog)
                    && segments[1].equalsIgnoreCase(schema)) {
                analysisPolicies.add(tablePolicy(policy, segments[1] + "." + segments[2]));
                analysisPolicies.add(tablePolicy(policy, segments[2]));
            }
        }
        return List.copyOf(analysisPolicies);
    }

    private static TablePolicy tablePolicy(
            TablePolicyService.VersionedPolicy policy,
            String qualifiedTable) {
        return new TablePolicy(
                qualifiedTable,
                policy.previewAllowed(),
                policy.exportAllowed(),
                policy.requiresPartitionPredicate(),
                policy.partitionKeys());
    }
}
