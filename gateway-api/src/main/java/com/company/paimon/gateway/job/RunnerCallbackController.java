package com.company.paimon.gateway.job;

import com.company.paimon.gateway.execution.QueryExecutionEventService;
import org.springframework.http.ResponseEntity;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.Objects;

@RestController
@RequestMapping("/internal/query-events")
public final class RunnerCallbackController {

    private final QueryExecutionEventService events;

    public RunnerCallbackController(QueryExecutionEventService events) {
        this.events = Objects.requireNonNull(events, "events");
    }

    @PostMapping
    public ResponseEntity<Map<String, Boolean>> apply(@RequestBody QueryCallback callback) {
        try {
            QueryJobTransitionResult result = events.apply(callback);
            return ResponseEntity.ok(Map.of("applied", result.applied()));
        } catch (SecurityException exception) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
        } catch (InvalidQueryJobTransitionException exception) {
            if (exception.isPermanentTerminalRegression()) {
                return ResponseEntity.ok(Map.of("applied", false));
            }
            return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("applied", false));
        }
    }
}
