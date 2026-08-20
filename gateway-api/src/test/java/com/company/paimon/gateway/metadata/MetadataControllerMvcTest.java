package com.company.paimon.gateway.metadata;

import com.company.paimon.gateway.auth.SecurityConfig;
import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.job.TrustedRequestContextResolver;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;
import java.util.Optional;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(MetadataController.class)
@Import({MetadataControllerMvcTest.TestConfig.class, SecurityConfig.class})
class MetadataControllerMvcTest {

    @Autowired
    private MockMvc mvc;

    @Autowired
    private TestRequestContextResolver contexts;

    @MockBean
    private MetadataService metadataService;

    @BeforeEach
    void setTrustedContext() {
        contexts.set(new TrustedRequestContext("trusted-tenant", "trusted-requester"));
    }

    @Test
    void missingTrustedContextIsDeniedEvenWhenTenantHeaderIsPresent() throws Exception {
        contexts.set(null);

        mvc.perform(get("/api/metadata/catalogs").header("X-Tenant-Id", "untrusted-tenant"))
                .andExpect(status().isForbidden());
    }

    @Test
    void derivesTenantFromTrustedContextInsteadOfRequestHeader() throws Exception {
        when(metadataService.catalogs("trusted-tenant")).thenReturn(List.of(new MetadataService.Catalog("sales")));

        mvc.perform(get("/api/metadata/catalogs").header("X-Tenant-Id", "untrusted-tenant"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data[0].name").value("sales"));

        verify(metadataService).catalogs("trusted-tenant");
    }

    @TestConfiguration
    static class TestConfig {

        @Bean
        @Primary
        TestRequestContextResolver trustedRequestContextResolver() {
            return new TestRequestContextResolver();
        }
    }

    static final class TestRequestContextResolver implements TrustedRequestContextResolver {
        private TrustedRequestContext context;

        void set(TrustedRequestContext context) {
            this.context = context;
        }

        @Override
        public Optional<TrustedRequestContext> resolve() {
            return Optional.ofNullable(context);
        }
    }
}
