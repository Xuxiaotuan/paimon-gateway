package com.company.paimon.gateway.policy;

import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.job.TrustedRequestContextResolver;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.Objects;

@RestController
@RequestMapping("/api/policies")
public final class PolicyController {

    private final TablePolicyService policies;
    private final TrustedRequestContextResolver contexts;

    public PolicyController(TablePolicyService policies, TrustedRequestContextResolver contexts) {
        this.policies = Objects.requireNonNull(policies, "policies");
        this.contexts = Objects.requireNonNull(contexts, "contexts");
    }

    @GetMapping
    public List<TablePolicyService.VersionedPolicy> current() {
        return policies.current(context().tenantId());
    }

    @PutMapping("/{catalog}/{schema}/{table}")
    public TablePolicyService.VersionedPolicy put(
            @PathVariable String catalog,
            @PathVariable String schema,
            @PathVariable String table,
            @RequestHeader(value = "If-Match", required = false) String ifMatch,
            @RequestBody PolicyRequest request) {
        try {
            return policies.put(
                    context(),
                    catalog,
                    schema,
                    table,
                    expectedVersion(ifMatch),
                    request.definition());
        } catch (TablePolicyService.PolicyVersionConflictException exception) {
            throw conflict(exception);
        } catch (IllegalArgumentException | NullPointerException exception) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, exception.getMessage(), exception);
        }
    }

    @DeleteMapping("/{catalog}/{schema}/{table}")
    public TablePolicyService.VersionedPolicy delete(
            @PathVariable String catalog,
            @PathVariable String schema,
            @PathVariable String table,
            @RequestHeader(value = "If-Match", required = false) String ifMatch) {
        try {
            return policies.delete(context(), catalog, schema, table, expectedVersion(ifMatch));
        } catch (TablePolicyService.PolicyVersionConflictException exception) {
            throw conflict(exception);
        } catch (IllegalArgumentException exception) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, exception.getMessage(), exception);
        }
    }

    private TrustedRequestContext context() {
        return contexts.resolve().orElseThrow(() ->
                new ResponseStatusException(HttpStatus.FORBIDDEN, "Trusted request context is required"));
    }

    private static long expectedVersion(String ifMatch) {
        if (ifMatch == null) {
            throw new TablePolicyService.PolicyVersionConflictException("If-Match is required");
        }
        try {
            return Long.parseLong(ifMatch);
        } catch (NumberFormatException exception) {
            throw new TablePolicyService.PolicyVersionConflictException("If-Match must be numeric");
        }
    }

    private static ResponseStatusException conflict(RuntimeException cause) {
        return new ResponseStatusException(HttpStatus.CONFLICT, cause.getMessage(), cause);
    }

    public record PolicyRequest(
            boolean previewAllowed,
            boolean exportAllowed,
            boolean requiresPartitionPredicate,
            List<String> partitionKeys) {

        private TablePolicyService.PolicyDefinition definition() {
            return new TablePolicyService.PolicyDefinition(
                    previewAllowed,
                    exportAllowed,
                    requiresPartitionPredicate,
                    partitionKeys);
        }
    }
}
