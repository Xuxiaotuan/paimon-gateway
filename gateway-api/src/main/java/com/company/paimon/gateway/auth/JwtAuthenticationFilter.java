package com.company.paimon.gateway.auth;

import com.company.paimon.gateway.common.ApiExceptionHandler;
import com.company.paimon.gateway.job.TrustedRequestContext;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpHeaders;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.AuthorityUtils;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.JwtException;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Objects;

final class JwtAuthenticationFilter extends OncePerRequestFilter {

    private final JwtTokenService tokens;

    JwtAuthenticationFilter(JwtTokenService tokens) {
        this.tokens = Objects.requireNonNull(tokens, "tokens");
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return !path.startsWith("/api/") || path.equals("/api/auth/login");
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
            throws ServletException, IOException {
        String authorization = request.getHeader(HttpHeaders.AUTHORIZATION);
        if (authorization == null) {
            filterChain.doFilter(request, response);
            return;
        }
        if (!authorization.startsWith("Bearer ") || authorization.length() == "Bearer ".length()) {
            unauthorized(response);
            return;
        }

        SecurityContext securityContext;
        try {
            TrustedRequestContext trustedContext = tokens.verifiedContext(authorization.substring("Bearer ".length()));
            securityContext = SecurityContextHolder.createEmptyContext();
            securityContext.setAuthentication(new UsernamePasswordAuthenticationToken(
                    trustedContext, null, AuthorityUtils.createAuthorityList("ROLE_GATEWAY_USER")));
        } catch (JwtException | IllegalArgumentException exception) {
            unauthorized(response);
            return;
        }

        SecurityContextHolder.setContext(securityContext);
        try {
            filterChain.doFilter(request, response);
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    private static void unauthorized(HttpServletResponse response) throws IOException {
        ApiExceptionHandler.writeUnauthorized(response);
    }
}
