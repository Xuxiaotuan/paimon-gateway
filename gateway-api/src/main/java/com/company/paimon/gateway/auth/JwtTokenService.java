package com.company.paimon.gateway.auth;

import com.nimbusds.jose.jwk.source.ImmutableSecret;
import com.nimbusds.jose.proc.SecurityContext;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2ErrorCodes;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwsHeader;
import org.springframework.security.oauth2.jwt.JwtClaimsSet;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtEncoderParameters;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.MappedJwtClaimSetConverter;
import org.springframework.security.oauth2.jwt.NimbusJwtEncoder;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;

import com.company.paimon.gateway.job.TrustedRequestContext;

import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

public final class JwtTokenService {

    static final Duration ACCESS_TOKEN_LIFETIME = Duration.ofHours(1);
    private static final OAuth2Error INVALID_TRUSTED_TOKEN = new OAuth2Error(
            OAuth2ErrorCodes.INVALID_TOKEN,
            "JWT must contain nonblank tenantId/requesterId and ordered iat/exp claims no more than one hour apart",
            null);

    private final AuthProperties properties;
    private final Clock clock;
    private final NimbusJwtEncoder encoder;
    private final JwtDecoder decoder;

    JwtTokenService(AuthProperties properties, Clock clock) {
        this.properties = Objects.requireNonNull(properties, "properties");
        this.clock = Objects.requireNonNull(clock, "clock");
        SecretKey secretKey = new SecretKeySpec(properties.jwtSecret().getBytes(StandardCharsets.UTF_8), "HmacSHA256");
        this.encoder = new NimbusJwtEncoder(new ImmutableSecret<SecurityContext>(secretKey));
        NimbusJwtDecoder jwtDecoder = NimbusJwtDecoder.withSecretKey(secretKey).macAlgorithm(MacAlgorithm.HS256).build();
        MappedJwtClaimSetConverter claimConverter = MappedJwtClaimSetConverter.withDefaults(java.util.Map.of());
        jwtDecoder.setClaimSetConverter(claims -> {
            var convertedClaims = claimConverter.convert(claims);
            if (!claims.containsKey("iat")) {
                convertedClaims.remove("iat");
            }
            return convertedClaims;
        });
        jwtDecoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
                JwtValidators.createDefault(), JwtTokenService::validateTrustedToken));
        this.decoder = jwtDecoder;
    }

    public String issueBootstrapAccessToken() {
        AuthProperties.BootstrapIdentity identity = properties.bootstrap();
        Instant issuedAt = clock.instant();
        JwtClaimsSet claims = JwtClaimsSet.builder()
                .subject(identity.username())
                .issuedAt(issuedAt)
                .expiresAt(issuedAt.plus(ACCESS_TOKEN_LIFETIME))
                .claim("tenantId", identity.tenantId())
                .claim("requesterId", identity.requesterId())
                .build();
        return encoder.encode(JwtEncoderParameters.from(
                JwsHeader.with(MacAlgorithm.HS256).type("JWT").build(), claims)).getTokenValue();
    }

    public TrustedRequestContext verifiedContext(String accessToken) {
        var jwt = decoder.decode(accessToken);
        return new TrustedRequestContext(jwt.getClaimAsString("tenantId"), jwt.getClaimAsString("requesterId"));
    }

    private static OAuth2TokenValidatorResult validateTrustedToken(Jwt jwt) {
        String tenantId = jwt.getClaimAsString("tenantId");
        String requesterId = jwt.getClaimAsString("requesterId");
        Instant issuedAt = jwt.getIssuedAt();
        Instant expiresAt = jwt.getExpiresAt();
        if (tenantId == null || tenantId.isBlank()
                || requesterId == null || requesterId.isBlank()
                || issuedAt == null || expiresAt == null
                || !expiresAt.isAfter(issuedAt)
                || Duration.between(issuedAt, expiresAt).compareTo(ACCESS_TOKEN_LIFETIME) > 0) {
            return OAuth2TokenValidatorResult.failure(INVALID_TRUSTED_TOKEN);
        }
        return OAuth2TokenValidatorResult.success();
    }
}
