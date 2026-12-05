package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.job.TrustedRequestContextResolver;
import com.company.paimon.gateway.pekko.PekkoTableInspectorClient;
import com.company.paimon.gateway.policy.TablePolicyService;
import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Objects;

@RestController
@RequestMapping("/api/metadata")
public final class PaimonRuntimeMetadataController {

    private final PaimonRuntimeMetadataService metadata;
    private final TrustedRequestContextResolver contexts;
    private final PekkoTableInspectorClient pekkoInspector;
    private final TablePolicyService policies;

    public PaimonRuntimeMetadataController(
            PaimonRuntimeMetadataService metadata,
            TrustedRequestContextResolver contexts) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.contexts = Objects.requireNonNull(contexts, "contexts");
        this.pekkoInspector = null;
        this.policies = null;
    }

    @Autowired
    public PaimonRuntimeMetadataController(
            PaimonRuntimeMetadataService metadata,
            TrustedRequestContextResolver contexts,
            ObjectProvider<PekkoTableInspectorClient> pekkoInspector,
            ObjectProvider<TablePolicyService> policies) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.contexts = Objects.requireNonNull(contexts, "contexts");
        this.pekkoInspector = pekkoInspector == null ? null : pekkoInspector.getIfAvailable();
        this.policies = policies == null ? null : policies.getIfAvailable();
    }

    @GetMapping("/{catalog}/{schema}/{table}/runtime/{kind}")
    public ResponseEntity<PaimonRuntimeMetadataService.MetadataResult> runtimeMetadata(
            @PathVariable String catalog,
            @PathVariable String schema,
            @PathVariable String table,
            @PathVariable String kind) {
        PaimonRuntimeMetadataService.Kind parsedKind;
        try {
            parsedKind = PaimonRuntimeMetadataService.Kind.parse(kind);
        } catch (IllegalArgumentException failure) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Runtime metadata request is invalid", failure);
        }
        TrustedRequestContext context = contexts.resolve().orElseThrow(() ->
                new ResponseStatusException(HttpStatus.FORBIDDEN, "Trusted request context is required"));
        if (pekkoInspector != null) {
            if (policies != null) {
                String qualified = catalog + "." + schema + "." + table;
                boolean authorized = policies.current(context.tenantId()).stream()
                        .anyMatch(p -> p.previewAllowed() && p.qualifiedTable().equalsIgnoreCase(qualified));
                if (!authorized) {
                    throw new ResponseStatusException(
                            HttpStatus.FORBIDDEN, "Runtime metadata access is not authorized");
                }
            }
            try {
                String normalizedKind = parsedKind.name().toLowerCase(java.util.Locale.ROOT);
                JsonNode data = pekkoInspector.runtimeMetadata(catalog, schema, table, normalizedKind);
                java.time.Instant now = java.time.Instant.now();
                return ResponseEntity.ok(new PaimonRuntimeMetadataService.MetadataResult(
                        PaimonRuntimeMetadataService.Status.READY,
                        normalizedKind,
                        data,
                        null,
                        now,
                        now.plusSeconds(60)));
            } catch (IllegalArgumentException notFound) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, notFound.getMessage(), notFound);
            } catch (IllegalStateException unavailable) {
                throw new ResponseStatusException(
                        HttpStatus.BAD_GATEWAY, "Runtime metadata result is unavailable", unavailable);
            }
        }
        try {
            PaimonRuntimeMetadataService.MetadataResult result =
                    metadata.fetch(context, catalog, schema, table, kind);
            HttpStatus status = result.status() == PaimonRuntimeMetadataService.Status.READY
                    ? HttpStatus.OK
                    : HttpStatus.ACCEPTED;
            return ResponseEntity.status(status).body(result);
        } catch (SecurityException failure) {
            throw new ResponseStatusException(
                    HttpStatus.FORBIDDEN, "Runtime metadata access is not authorized", failure);
        } catch (IllegalArgumentException failure) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Runtime metadata request is invalid", failure);
        } catch (PaimonRuntimeMetadataService.ResultUnavailableException failure) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_GATEWAY, "Runtime metadata result is unavailable", failure);
        }
    }

    @GetMapping("/{catalog}/{schema}/{table}/inspect")
    public ResponseEntity<JsonNode> inspectTable(
            @PathVariable String catalog,
            @PathVariable String schema,
            @PathVariable String table) {
        TrustedRequestContext context = contexts.resolve().orElseThrow(() ->
                new ResponseStatusException(HttpStatus.FORBIDDEN, "Trusted request context is required"));
        if (pekkoInspector == null) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE, "Pekko native table inspector is not enabled");
        }
        if (policies != null) {
            String qualified = catalog + "." + schema + "." + table;
            boolean authorized = policies.current(context.tenantId()).stream()
                    .anyMatch(p -> p.previewAllowed() && p.qualifiedTable().equalsIgnoreCase(qualified));
            if (!authorized) {
                throw new ResponseStatusException(
                        HttpStatus.FORBIDDEN, "Table storage inspection is not authorized");
            }
        }
        try {
            return ResponseEntity.ok(pekkoInspector.inspect(catalog, schema, table));
        } catch (IllegalArgumentException notFound) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, notFound.getMessage(), notFound);
        } catch (IllegalStateException unavailable) {
            throw new ResponseStatusException(HttpStatus.BAD_GATEWAY, unavailable.getMessage(), unavailable);
        }
    }
}
