package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.job.TrustedRequestContextResolver;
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

    public PaimonRuntimeMetadataController(
            PaimonRuntimeMetadataService metadata,
            TrustedRequestContextResolver contexts) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.contexts = Objects.requireNonNull(contexts, "contexts");
    }

    @GetMapping("/{catalog}/{schema}/{table}/runtime/{kind}")
    public ResponseEntity<PaimonRuntimeMetadataService.MetadataResult> runtimeMetadata(
            @PathVariable String catalog,
            @PathVariable String schema,
            @PathVariable String table,
            @PathVariable String kind) {
        try {
            PaimonRuntimeMetadataService.Kind.parse(kind);
        } catch (IllegalArgumentException failure) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Runtime metadata request is invalid", failure);
        }
        TrustedRequestContext context = contexts.resolve().orElseThrow(() ->
                new ResponseStatusException(HttpStatus.FORBIDDEN, "Trusted request context is required"));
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
}
