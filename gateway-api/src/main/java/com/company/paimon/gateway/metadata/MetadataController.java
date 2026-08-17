package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.common.ApiResponse;
import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.job.TrustedRequestContextResolver;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;

@RestController
@RequestMapping("/api/metadata")
public class MetadataController {

    private final MetadataService metadataService;
    private final TrustedRequestContextResolver contexts;

    public MetadataController(MetadataService metadataService, TrustedRequestContextResolver contexts) {
        this.metadataService = metadataService;
        this.contexts = contexts;
    }

    @GetMapping("/catalogs")
    public ApiResponse<List<MetadataService.Catalog>> catalogs() {
        return ApiResponse.success(metadataService.catalogs(trustedContext().tenantId()));
    }

    @GetMapping("/{catalog}/schemas")
    public ApiResponse<List<MetadataService.Schema>> schemas(
            @PathVariable String catalog) {
        return ApiResponse.success(metadataService.schemas(trustedContext().tenantId(), catalog));
    }

    @GetMapping("/{catalog}/{schema}/tables")
    public ApiResponse<List<MetadataService.Table>> tables(
            @PathVariable String catalog,
            @PathVariable String schema) {
        return ApiResponse.success(metadataService.tables(trustedContext().tenantId(), catalog, schema));
    }

    private TrustedRequestContext trustedContext() {
        return contexts.resolve().orElseThrow(
                () -> new ResponseStatusException(HttpStatus.FORBIDDEN, "Trusted request context is required"));
    }
}
