package com.company.paimon.gateway.result;

import com.company.paimon.gateway.audit.QueryAuditService;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.Resource;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.net.URI;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Objects;

@RestController
@RequestMapping("/api/query-results")
public final class ResultDownloadController {

    private final ResultAccessService results;
    private final QueryAuditService audit;
    private final PreviewResultCache previewCache;

    public ResultDownloadController(ResultAccessService results, QueryAuditService audit) {
        this.results = Objects.requireNonNull(results, "results");
        this.audit = Objects.requireNonNull(audit, "audit");
        this.previewCache = null;
    }

    @Autowired
    public ResultDownloadController(
            ResultAccessService results,
            QueryAuditService audit,
            ObjectProvider<PreviewResultCache> previewCache) {
        this.results = Objects.requireNonNull(results, "results");
        this.audit = Objects.requireNonNull(audit, "audit");
        this.previewCache = previewCache == null ? null : previewCache.getIfAvailable();
    }

    @GetMapping("/download")
    public ResponseEntity<Resource> download(@RequestParam String token) {
        try {
            ResultAccessService.ValidatedDownload download = results.download(
                    URI.create("http://gateway.invalid/api/query-results/download?token=" + token));
            Path output = download.output();
            byte[] cached = previewCache == null ? null : previewCache.get(output);
            Resource resource;
            if (cached != null) {
                audit.recordDownload(download, QueryAuditService.DownloadOutcome.SUCCESS);
                resource = new ByteArrayResource(cached);
            } else {
                resource = new AuditedDownloadResource(download, audit);
            }
            return ResponseEntity.ok()
                    .contentType(contentType(output))
                    .header(HttpHeaders.CONTENT_DISPOSITION,
                            ContentDisposition.attachment().filename(output.getFileName().toString()).build().toString())
                    .body(resource);
        } catch (IllegalStateException exception) {
            throw new ResponseStatusException(HttpStatus.GONE, "Result is unavailable", exception);
        } catch (SecurityException | IllegalArgumentException exception) {
            HttpStatus status = "Download URL has expired".equals(exception.getMessage())
                    ? HttpStatus.GONE
                    : HttpStatus.UNAUTHORIZED;
            throw new ResponseStatusException(status, "Result download is unavailable", exception);
        }
    }

    private static MediaType contentType(Path output) {
        String name = output.getFileName().toString().toLowerCase(Locale.ROOT);
        if (name.endsWith(".csv")) {
            return new MediaType("text", "csv");
        }
        if (name.endsWith(".json")) {
            return MediaType.APPLICATION_JSON;
        }
        return MediaType.APPLICATION_OCTET_STREAM;
    }
}
