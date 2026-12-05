package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.job.TrustedRequestContextResolver;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class PaimonRuntimeMetadataControllerMvcTest {

    private final TrustedRequestContext context = new TrustedRequestContext("tenant-a", "requester-a");
    private PaimonRuntimeMetadataService service;
    private TestRequestContextResolver contexts;
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        service = mock(PaimonRuntimeMetadataService.class);
        contexts = new TestRequestContextResolver(context);
        mvc = MockMvcBuilders.standaloneSetup(
                new PaimonRuntimeMetadataController(service, contexts)).build();
    }

    @Test
    void cacheMissReturnsAcceptedPendingBodyWithoutSecrets() throws Exception {
        UUID queryId = UUID.randomUUID();
        when(service.fetch(context, "sales", "reporting", "orders", "snapshots"))
                .thenReturn(new PaimonRuntimeMetadataService.MetadataResult(
                        PaimonRuntimeMetadataService.Status.PENDING,
                        "snapshots",
                        null,
                        queryId,
                        null,
                        null));

        mvc.perform(get("/api/metadata/sales/reporting/orders/runtime/snapshots"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.kind").value("snapshots"))
                .andExpect(jsonPath("$.queryId").value(queryId.toString()))
                .andExpect(jsonPath("$.data").doesNotExist())
                .andExpect(jsonPath("$.cachedAt").doesNotExist())
                .andExpect(jsonPath("$.expiresAt").doesNotExist())
                .andExpect(jsonPath("$.jobToken").doesNotExist())
                .andExpect(jsonPath("$.resultPath").doesNotExist())
                .andExpect(jsonPath("$.signature").doesNotExist());
    }

    @Test
    void reusableResultReturnsOkReadyBody() throws Exception {
        Instant cachedAt = Instant.parse("2026-08-20T04:00:00Z");
        Instant expiresAt = Instant.parse("2026-08-20T04:00:45Z");
        when(service.fetch(context, "sales", "reporting", "orders", "snapshots"))
                .thenReturn(new PaimonRuntimeMetadataService.MetadataResult(
                        PaimonRuntimeMetadataService.Status.READY,
                        "snapshots",
                        new ObjectMapper().readTree("{\"rows\":[[42]]}"),
                        null,
                        cachedAt,
                        expiresAt));

        mvc.perform(get("/api/metadata/sales/reporting/orders/runtime/snapshots"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("READY"))
                .andExpect(jsonPath("$.kind").value("snapshots"))
                .andExpect(jsonPath("$.data.rows[0][0]").value(42))
                .andExpect(jsonPath("$.cachedAt").value("2026-08-20T04:00:00Z"))
                .andExpect(jsonPath("$.expiresAt").value("2026-08-20T04:00:45Z"))
                .andExpect(jsonPath("$.queryId").doesNotExist());
    }

    @Test
    void missingTrustedContextReturnsForbiddenWithoutCallingService() throws Exception {
        contexts.context = null;

        mvc.perform(get("/api/metadata/sales/reporting/orders/runtime/snapshots"))
                .andExpect(status().isForbidden());

        verifyNoInteractions(service);
    }

    @Test
    void nonPolicyTableReturnsForbidden() throws Exception {
        when(service.fetch(any(), eq("sales"), eq("reporting"), eq("orders"), eq("snapshots")))
                .thenThrow(new SecurityException("Runtime metadata access is not authorized"));

        mvc.perform(get("/api/metadata/sales/reporting/orders/runtime/snapshots"))
                .andExpect(status().isForbidden());
    }

    @Test
    void unsupportedKindOrInjectedSuffixReturnsBadRequest() throws Exception {
        mvc.perform(get("/api/metadata/sales/reporting/orders/runtime/snapshots%24files"))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(service);
    }

    @Test
    void injectedSystemTablePathReturnsBadRequest() throws Exception {
        when(service.fetch(context, "sales", "reporting", "orders$snapshots", "files"))
                .thenThrow(new IllegalArgumentException("Runtime metadata path is invalid"));

        mvc.perform(get("/api/metadata/sales/reporting/orders$snapshots/runtime/files"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void unavailableResultReturnsGenericBadGatewayResponse() throws Exception {
        when(service.fetch(any(), eq("sales"), eq("reporting"), eq("orders"), eq("files")))
                .thenThrow(new PaimonRuntimeMetadataService.ResultUnavailableException());

        mvc.perform(get("/api/metadata/sales/reporting/orders/runtime/files"))
                .andExpect(status().isBadGateway())
                .andExpect(content().string(org.hamcrest.Matchers.not(
                        org.hamcrest.Matchers.containsString("file:///"))));
    }

    private static final class TestRequestContextResolver implements TrustedRequestContextResolver {
        private TrustedRequestContext context;

        private TestRequestContextResolver(TrustedRequestContext context) {
            this.context = context;
        }

        @Override
        public Optional<TrustedRequestContext> resolve() {
            return Optional.ofNullable(context);
        }
    }
}
