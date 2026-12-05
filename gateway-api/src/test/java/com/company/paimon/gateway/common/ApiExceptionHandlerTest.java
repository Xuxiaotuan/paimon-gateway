package com.company.paimon.gateway.common;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.http.HttpStatus;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(OutputCaptureExtension.class)
class ApiExceptionHandlerTest {

    @Test
    void logsUnexpectedFailuresWithoutExposingTheirDetails(CapturedOutput output) {
        ApiExceptionHandler handler = new ApiExceptionHandler();

        var response = handler.internalError(new IllegalStateException("upstream Gravitino detail"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
        assertThat(response.getBody()).isEqualTo(
                new ApiExceptionHandler.ApiError("INTERNAL_ERROR", "Internal server error"));
        assertThat(output.getOut() + output.getErr())
                .contains("Unhandled API exception")
                .contains("upstream Gravitino detail");
    }
}
