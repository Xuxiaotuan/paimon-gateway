package com.company.paimon.gateway.auth;

import com.company.paimon.gateway.job.TrustedRequestContext;
import com.company.paimon.gateway.job.TrustedRequestContextResolver;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Objects;

@RestController
@RequestMapping("/api/auth")
@ConditionalOnProperty(prefix = "gateway.auth", name = "enabled", havingValue = "true", matchIfMissing = true)
public final class AuthController {

    private final AuthProperties properties;
    private final JwtTokenService tokens;
    private final TrustedRequestContextResolver contexts;

    public AuthController(AuthProperties properties, JwtTokenService tokens, TrustedRequestContextResolver contexts) {
        this.properties = Objects.requireNonNull(properties, "properties");
        this.tokens = Objects.requireNonNull(tokens, "tokens");
        this.contexts = Objects.requireNonNull(contexts, "contexts");
    }

    @PostMapping("/login")
    public ResponseEntity<AccessTokenResponse> login(@RequestBody LoginRequest request) {
        AuthProperties.BootstrapIdentity identity = properties.bootstrap();
        boolean usernameMatches = matches(request.username(), identity.username());
        boolean passwordMatches = matches(request.password(), identity.password());
        if (!usernameMatches || !passwordMatches) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Authentication failed");
        }
        return ResponseEntity.ok(new AccessTokenResponse(tokens.issueBootstrapAccessToken(), "Bearer", 3600));
    }

    @GetMapping("/me")
    public IdentityResponse me() {
        TrustedRequestContext context = contexts.resolve()
                .orElseThrow(() -> new IllegalStateException("Authenticated trusted context is required"));
        return new IdentityResponse(context.tenantId(), context.requesterId());
    }

    private static boolean matches(String received, String configured) {
        return received != null && MessageDigest.isEqual(
                received.getBytes(StandardCharsets.UTF_8), configured.getBytes(StandardCharsets.UTF_8));
    }

    public record LoginRequest(String username, String password) {
    }

    public record AccessTokenResponse(String accessToken, String tokenType, long expiresIn) {
    }

    public record IdentityResponse(String tenantId, String requesterId) {
    }
}
