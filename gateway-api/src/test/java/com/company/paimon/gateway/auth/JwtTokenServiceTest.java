package com.company.paimon.gateway.auth;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import org.junit.jupiter.api.Test;
import org.springframework.security.oauth2.jwt.JwtException;

import java.time.Clock;
import java.time.Instant;
import java.util.Date;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JwtTokenServiceTest {

    private static final String JWT_SECRET = "jwt-token-service-test-secret-at-least-32-bytes";

    private final JwtTokenService tokens = new JwtTokenService(
            new AuthProperties(true, JWT_SECRET,
                    new AuthProperties.BootstrapIdentity(
                            "test-user", "test-password", "trusted-tenant", "trusted-requester")),
            Clock.systemUTC());

    @Test
    void correctlySignedTokenWithoutExpirationIsRejected() throws Exception {
        // Catches removal of the required exp claim validator.
        String accessToken = signedToken("trusted-tenant", "trusted-requester", Instant.now(), null);

        assertThatThrownBy(() -> tokens.verifiedContext(accessToken))
                .isInstanceOf(JwtException.class);
    }

    @Test
    void correctlySignedTokenWithoutIssuedAtIsRejected() throws Exception {
        // Catches removal of the required iat claim validator.
        String accessToken = signedToken(
                "trusted-tenant", "trusted-requester", null, Instant.now().plusSeconds(3600));

        assertThatThrownBy(() -> tokens.verifiedContext(accessToken))
                .isInstanceOf(JwtException.class);
    }

    @Test
    void correctlySignedTokenWithExpirationNotAfterIssuedAtIsRejected() throws Exception {
        // Catches removal of strict iat-before-exp timestamp ordering.
        Instant issuedAt = Instant.now().plusSeconds(30);
        String accessToken = signedToken("trusted-tenant", "trusted-requester", issuedAt, issuedAt);

        assertThatThrownBy(() -> tokens.verifiedContext(accessToken))
                .isInstanceOf(JwtException.class);
    }

    @Test
    void correctlySignedTokenWithLifetimeOverOneHourIsRejected() throws Exception {
        // Catches removal of the one-hour maximum token lifetime validator.
        Instant issuedAt = Instant.now();
        String accessToken = signedToken(
                "trusted-tenant", "trusted-requester", issuedAt, issuedAt.plusSeconds(3601));

        assertThatThrownBy(() -> tokens.verifiedContext(accessToken))
                .isInstanceOf(JwtException.class);
    }

    @Test
    void correctlySignedTokenWithBlankTenantIdentityIsRejectedByJwtValidation() throws Exception {
        // Catches removal of the nonblank tenantId claim validator.
        Instant issuedAt = Instant.now();
        String accessToken = signedToken(" ", "trusted-requester", issuedAt, issuedAt.plusSeconds(3600));

        assertThatThrownBy(() -> tokens.verifiedContext(accessToken))
                .isInstanceOf(JwtException.class);
    }

    @Test
    void correctlySignedTokenWithBlankRequesterIdentityIsRejectedByJwtValidation() throws Exception {
        // Catches removal of the nonblank requesterId claim validator.
        Instant issuedAt = Instant.now();
        String accessToken = signedToken("trusted-tenant", " ", issuedAt, issuedAt.plusSeconds(3600));

        assertThatThrownBy(() -> tokens.verifiedContext(accessToken))
                .isInstanceOf(JwtException.class);
    }

    private String signedToken(
            String tenantId, String requesterId, Instant issuedAt, Instant expiresAt) throws Exception {
        JWTClaimsSet.Builder claims = new JWTClaimsSet.Builder()
                .claim("tenantId", tenantId)
                .claim("requesterId", requesterId);
        if (issuedAt != null) {
            claims.issueTime(Date.from(issuedAt));
        }
        if (expiresAt != null) {
            claims.expirationTime(Date.from(expiresAt));
        }
        SignedJWT token = new SignedJWT(new JWSHeader(JWSAlgorithm.HS256), claims.build());
        token.sign(new MACSigner(JWT_SECRET));
        return token.serialize();
    }
}
