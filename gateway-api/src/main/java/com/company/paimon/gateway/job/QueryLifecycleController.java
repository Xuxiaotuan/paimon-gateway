package com.company.paimon.gateway.job;

import com.company.paimon.gateway.result.ResultAccessService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.UUID;

@RestController
@RequestMapping("/api/queries")
public final class QueryLifecycleController {

    private final QueryLifecycleService lifecycle;
    private final TrustedRequestContextResolver contexts;

    public QueryLifecycleController(QueryLifecycleService lifecycle, TrustedRequestContextResolver contexts) {
        this.lifecycle = Objects.requireNonNull(lifecycle, "lifecycle");
        this.contexts = Objects.requireNonNull(contexts, "contexts");
    }

    @GetMapping
    public List<QueryLifecycleService.QuerySummary> list(
            @RequestParam(defaultValue = "100") int limit) {
        try {
            return lifecycle.list(context(), limit);
        } catch (IllegalArgumentException exception) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Query list request is invalid", exception);
        }
    }

    @GetMapping("/{queryId}")
    public QueryLifecycleService.QuerySummary detail(
            @PathVariable UUID queryId,
            @RequestParam(defaultValue = "0") int attempt) {
        try {
            return lifecycle.detail(queryId, attempt, context());
        } catch (NoSuchElementException exception) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Query job was not found", exception);
        } catch (IllegalArgumentException exception) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Query detail request is invalid", exception);
        }
    }

    @GetMapping("/{queryId}/status")
    public QueryLifecycleService.QueryStatusResponse status(
            @PathVariable UUID queryId,
            @RequestParam(defaultValue = "0") int attempt) {
        try {
            return lifecycle.status(queryId, attempt, context());
        } catch (NoSuchElementException exception) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Query job was not found", exception);
        } catch (IllegalArgumentException exception) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Query status request is invalid", exception);
        }
    }

    @GetMapping("/{queryId}/download")
    public DownloadResponse download(
            @PathVariable UUID queryId,
            @RequestParam(defaultValue = "0") int attempt) {
        try {
            ResultAccessService.DownloadGrant grant = lifecycle.authorizeDownload(queryId, attempt, context());
            return new DownloadResponse(grant.url().toString(), grant.expiresAt());
        } catch (SecurityException exception) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, exception.getMessage(), exception);
        } catch (NoSuchElementException exception) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, exception.getMessage(), exception);
        } catch (IllegalStateException exception) {
            throw new ResponseStatusException(HttpStatus.GONE, exception.getMessage(), exception);
        }
    }

    @PostMapping("/{queryId}/cancel")
    public ResponseEntity<Void> cancel(
            @PathVariable UUID queryId,
            @RequestParam(defaultValue = "0") int attempt) {
        try {
            lifecycle.cancel(queryId, attempt, context());
            return ResponseEntity.accepted().build();
        } catch (SecurityException exception) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, exception.getMessage(), exception);
        } catch (NoSuchElementException exception) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, exception.getMessage(), exception);
        } catch (QueryLifecycleService.CancellationConflictException exception) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Query job cannot be cancelled", exception);
        }
    }

    private TrustedRequestContext context() {
        return contexts.resolve().orElseThrow(() ->
                new ResponseStatusException(HttpStatus.FORBIDDEN, "Trusted request context is required"));
    }

    public record DownloadResponse(String downloadUrl, Instant expiresAt) {
    }
}
