package com.company.paimon.gateway.common;

import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.NoHandlerFoundException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.NoSuchElementException;

@RestControllerAdvice
public final class ApiExceptionHandler {

    private static final Logger LOGGER = LoggerFactory.getLogger(ApiExceptionHandler.class);
    private static final ApiError UNAUTHORIZED = new ApiError("UNAUTHORIZED", "Authentication is required");

    @ExceptionHandler(ResponseStatusException.class)
    ResponseEntity<ApiError> responseStatus(ResponseStatusException failure) {
        return response(failure.getStatusCode().value());
    }

    @ExceptionHandler({
            HttpMessageNotReadableException.class,
            MethodArgumentTypeMismatchException.class,
            MissingServletRequestParameterException.class,
            IllegalArgumentException.class
    })
    ResponseEntity<ApiError> badRequest(Exception failure) {
        return response(HttpStatus.BAD_REQUEST.value());
    }

    @ExceptionHandler({NoSuchElementException.class, NoHandlerFoundException.class, NoResourceFoundException.class})
    ResponseEntity<ApiError> notFound(Exception failure) {
        return response(HttpStatus.NOT_FOUND.value());
    }

    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    ResponseEntity<ApiError> methodNotAllowed(HttpRequestMethodNotSupportedException failure) {
        return ResponseEntity.status(HttpStatus.METHOD_NOT_ALLOWED)
                .contentType(MediaType.APPLICATION_JSON)
                .body(new ApiError("METHOD_NOT_ALLOWED", "Request method is not allowed"));
    }

    @ExceptionHandler(SecurityException.class)
    ResponseEntity<ApiError> forbidden(SecurityException failure) {
        return response(HttpStatus.FORBIDDEN.value());
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<ApiError> internalError(Exception failure) {
        LOGGER.error("Unhandled API exception", failure);
        return response(HttpStatus.INTERNAL_SERVER_ERROR.value());
    }

    public static void writeUnauthorized(HttpServletResponse response) throws IOException {
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.getWriter().write("{\"code\":\"UNAUTHORIZED\",\"message\":\"Authentication is required\"}");
    }

    private static ResponseEntity<ApiError> response(int status) {
        ErrorDefinition definition = ErrorDefinition.from(status);
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON);
        if (status == HttpStatus.UNAUTHORIZED.value()) {
            builder.header(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        }
        return builder.body(definition.error());
    }

    private record ErrorDefinition(ApiError error) {
        private static ErrorDefinition from(int status) {
            return switch (status) {
                case 400 -> new ErrorDefinition(new ApiError("BAD_REQUEST", "Request is invalid"));
                case 401 -> new ErrorDefinition(UNAUTHORIZED);
                case 403 -> new ErrorDefinition(new ApiError("FORBIDDEN", "Access is forbidden"));
                case 404 -> new ErrorDefinition(new ApiError("NOT_FOUND", "Resource was not found"));
                case 409 -> new ErrorDefinition(new ApiError("CONFLICT", "Request conflicts with current state"));
                case 410 -> new ErrorDefinition(new ApiError("GONE", "Resource is no longer available"));
                default -> new ErrorDefinition(new ApiError("INTERNAL_ERROR", "Internal server error"));
            };
        }
    }

    public record ApiError(String code, String message) {
    }
}
