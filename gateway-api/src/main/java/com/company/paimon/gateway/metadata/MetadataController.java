package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.common.ApiResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/metadata")
public class MetadataController {

    private final MetadataService metadataService;

    public MetadataController(MetadataService metadataService) {
        this.metadataService = metadataService;
    }

    @GetMapping("/catalogs")
    public ApiResponse<List<MetadataService.Catalog>> catalogs(@RequestHeader("X-Tenant-Id") String tenantId) {
        return ApiResponse.success(metadataService.catalogs(tenantId));
    }

    @GetMapping("/{catalog}/schemas")
    public ApiResponse<List<MetadataService.Schema>> schemas(
            @RequestHeader("X-Tenant-Id") String tenantId,
            @PathVariable String catalog) {
        return ApiResponse.success(metadataService.schemas(tenantId, catalog));
    }

    @GetMapping("/{catalog}/{schema}/tables")
    public ApiResponse<List<MetadataService.Table>> tables(
            @RequestHeader("X-Tenant-Id") String tenantId,
            @PathVariable String catalog,
            @PathVariable String schema) {
        return ApiResponse.success(metadataService.tables(tenantId, catalog, schema));
    }
}
