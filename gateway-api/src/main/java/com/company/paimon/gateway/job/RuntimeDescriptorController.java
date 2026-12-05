package com.company.paimon.gateway.job;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.UUID;

@RestController
@RequestMapping("/internal/query-jobs")
public final class RuntimeDescriptorController {

    private final QuerySubmissionService submissions;

    public RuntimeDescriptorController(QuerySubmissionService submissions) {
        this.submissions = Objects.requireNonNull(submissions, "submissions");
    }

    @GetMapping("/{queryId}/attempts/{attempt}/runtime-descriptor")
    public ResponseEntity<RuntimeDescriptor> descriptor(
            @PathVariable UUID queryId,
            @PathVariable int attempt,
            @RequestHeader("X-Job-Token") String jobToken) {
        try {
            return ResponseEntity.ok(submissions.runtimeDescriptor(queryId, attempt, jobToken));
        } catch (SecurityException exception) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
        } catch (NoSuchElementException exception) {
            return ResponseEntity.notFound().build();
        }
    }
}
