package com.company.paimon.gateway.result;

import org.springframework.core.io.FileSystemResource;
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

import java.net.URI;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Objects;

@RestController
@RequestMapping("/api/query-results")
public final class ResultDownloadController {

    private final ResultAccessService results;

    public ResultDownloadController(ResultAccessService results) {
        this.results = Objects.requireNonNull(results, "results");
    }

    @GetMapping("/download")
    public ResponseEntity<Resource> download(@RequestParam String token) {
        try {
            Path output = results.download(URI.create("http://gateway.invalid/api/query-results/download?token=" + token));
            Resource resource = new FileSystemResource(output);
            return ResponseEntity.ok()
                    .contentType(contentType(output))
                    .header(HttpHeaders.CONTENT_DISPOSITION,
                            ContentDisposition.attachment().filename(output.getFileName().toString()).build().toString())
                    .body(resource);
        } catch (IllegalStateException exception) {
            return ResponseEntity.status(HttpStatus.GONE).build();
        } catch (SecurityException | IllegalArgumentException exception) {
            HttpStatus status = "Download URL has expired".equals(exception.getMessage())
                    ? HttpStatus.GONE
                    : HttpStatus.UNAUTHORIZED;
            return ResponseEntity.status(status).build();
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
