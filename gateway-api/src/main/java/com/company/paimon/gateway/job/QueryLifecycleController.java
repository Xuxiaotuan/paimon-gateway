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
        }
    }

    private TrustedRequestContext context() {
        return contexts.resolve().orElseThrow(() ->
                new ResponseStatusException(HttpStatus.FORBIDDEN, "Trusted request context is required"));
    }

    public record DownloadResponse(String downloadUrl, Instant expiresAt) {
    }
}
