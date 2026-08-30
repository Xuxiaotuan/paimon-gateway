package com.company.paimon.gateway.auth;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.jayway.jsonpath.JsonPath;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.policy.TablePolicyService;
import io.fabric8.kubernetes.client.KubernetesClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "gateway.auth.enabled=true",
        "gateway.auth.jwt-secret=auth-controller-mvc-test-secret-at-least-32-bytes",
        "gateway.auth.bootstrap.username=test-user",
        "gateway.auth.bootstrap.password=test-password",
        "gateway.auth.bootstrap.tenant-id=trusted-tenant",
        "gateway.auth.bootstrap.requester-id=trusted-requester"
})
@AutoConfigureMockMvc
@Import(AuthControllerMvcTest.TestConfig.class)
class AuthControllerMvcTest {

    @Autowired
    private MockMvc mvc;

    @MockBean
    private KubernetesClient kubernetesClient;

    @Autowired
    private RecordingFlinkJobGateway flink;

    @Autowired
    private org.springframework.context.ApplicationContext applicationContext;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private TablePolicyService policies;

    @BeforeEach
    void clearFlinkSubmissions() {
        flink.clear();
        jdbc.update("DELETE FROM query_audit_event");
        jdbc.update("DELETE FROM table_policy_version");
        policies.put(new TrustedRequestContext("trusted-tenant", "trusted-requester"),
                "sales", "reporting", "orders", 0,
                new TablePolicyService.PolicyDefinition(true, true, false, List.of()));
    }

    @Test
    void apiMeRejectsMissingBearerToken() throws Exception {
        mvc.perform(get("/api/auth/me"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void authenticationUsesNoGeneratedSpringSecurityUser() {
        assertThat(applicationContext.getBeansOfType(UserDetailsService.class)).isEmpty();
    }

    @Test
    void loginWithConfiguredCredentialsReturnsOneHourBearerToken() throws Exception {
        mvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"test-user\",\"password\":\"test-password\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.accessToken").isNotEmpty())
                .andExpect(jsonPath("$.tokenType").value("Bearer"))
                .andExpect(jsonPath("$.expiresIn").value(3600));
    }

    @Test
    void validBearerTokenResolvesTrustedIdentityFromVerifiedJwt() throws Exception {
        String accessToken = login("test-user", "test-password");

        mvc.perform(get("/api/auth/me").header(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value("trusted-tenant"))
                .andExpect(jsonPath("$.requesterId").value("trusted-requester"));
    }

    @Test
    void malformedBearerTokenIsRejectedWithBearerChallenge() throws Exception {
        mvc.perform(get("/api/auth/me").header(HttpHeaders.AUTHORIZATION, "Bearer not-a-jwt"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string(HttpHeaders.WWW_AUTHENTICATE, "Bearer"));
    }

    @Test
    void bearerTokenWithInvalidSignatureIsRejectedWithBearerChallenge() throws Exception {
        mvc.perform(get("/api/auth/me").header(HttpHeaders.AUTHORIZATION, "Bearer " + forgedAccessToken()))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string(HttpHeaders.WWW_AUTHENTICATE, "Bearer"));
    }

    @Test
    void downstreamIllegalArgumentExceptionIsNotRewrittenAsUnauthorized() throws Exception {
        // Catches moving filterChain.doFilter back inside the token-validation catch block.
        JwtAuthenticationFilter filter = new JwtAuthenticationFilter(applicationContext.getBean(JwtTokenService.class));
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/test/downstream-failure");
        request.addHeader(HttpHeaders.AUTHORIZATION, "Bearer " + login("test-user", "test-password"));
        MockHttpServletResponse response = new MockHttpServletResponse();

        assertThatThrownBy(() -> filter.doFilter(
                request, response, (downstreamRequest, downstreamResponse) -> {
                    throw new IllegalArgumentException("downstream failure");
                }))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("downstream failure");
    }

    @Test
    void loginRejectsInvalidBootstrapPassword() throws Exception {
        mvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"test-user\",\"password\":\"wrong-password\"}"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void forgedIdentityInputsCannotOverrideVerifiedJwtClaims() throws Exception {
        MvcResult login = mvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"username":"test-user","password":"test-password",
                                 "tenantId":"forged-tenant","requesterId":"forged-requester"}
                                """))
                .andExpect(status().isOk())
                .andReturn();
        String accessToken = JsonPath.read(login.getResponse().getContentAsString(), "$.accessToken");

        mvc.perform(get("/api/auth/me")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken)
                        .header("X-Tenant-Id", "forged-header-tenant")
                        .header("X-Requester-Id", "forged-header-requester"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tenantId").value("trusted-tenant"))
                .andExpect(jsonPath("$.requesterId").value("trusted-requester"));
    }

    @Test
    void internalRuntimeDescriptorUsesExistingJobTokenWithoutBrowserJwt() throws Exception {
        String accessToken = login("test-user", "test-password");
        MvcResult submission = mvc.perform(post("/api/queries")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken)
                        .header("Idempotency-Key", "internal-job-token-test")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"intent":"PREVIEW","policySnapshot":"{}","catalog":"sales",
                                 "schema":"reporting","sql":"SELECT order_id FROM orders LIMIT 10"}
                                """))
                .andExpect(status().isAccepted())
                .andReturn();
        String queryId = JsonPath.read(submission.getResponse().getContentAsString(), "$.queryId");
        String jobToken = flink.onlySubmission().jobToken();

        mvc.perform(get("/internal/query-jobs/{queryId}/attempts/{attempt}/runtime-descriptor", queryId, 0)
                        .header("X-Job-Token", jobToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.queryId").value(queryId))
                .andExpect(jsonPath("$.jobToken").value(jobToken));
    }

    private String login(String username, String password) throws Exception {
        MvcResult result = mvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"" + username + "\",\"password\":\"" + password + "\"}"))
                .andExpect(status().isOk())
                .andReturn();
        return JsonPath.read(result.getResponse().getContentAsString(), "$.accessToken");
    }

    private String forgedAccessToken() throws Exception {
        JWTClaimsSet claims = new JWTClaimsSet.Builder()
                .subject("attacker")
                .claim("tenantId", "forged-tenant")
                .claim("requesterId", "forged-requester")
                .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
                .build();
        SignedJWT token = new SignedJWT(new JWSHeader(JWSAlgorithm.HS256), claims);
        token.sign(new MACSigner("forged-jwt-secret-that-is-at-least-32-bytes"));
        return token.serialize();
    }

    @TestConfiguration
    static class TestConfig {

        @Bean
        @Primary
        RecordingFlinkJobGateway recordingFlinkJobGateway() {
            return new RecordingFlinkJobGateway();
        }
    }

    static final class RecordingFlinkJobGateway implements FlinkJobGateway {
        private final List<Submission> submissions = new CopyOnWriteArrayList<>();

        @Override
        public void submit(QueryJob job, String resultPath, String jobToken) {
            submissions.add(new Submission(jobToken));
        }

        @Override
        public void cancel(QueryJob job) {
        }

        void clear() {
            submissions.clear();
        }

        Submission onlySubmission() throws InterruptedException {
            long deadline = System.nanoTime() + java.time.Duration.ofSeconds(3).toNanos();
            while (submissions.isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            if (submissions.size() != 1) {
                throw new AssertionError("Expected one Flink submission but found " + submissions.size());
            }
            return submissions.get(0);
        }
    }

    private record Submission(String jobToken) {
    }
}
