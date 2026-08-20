package com.company.paimon.gateway.job;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Objects;
import java.util.UUID;

public final class JobTokenService {

    private static final String HMAC_SHA_256 = "HmacSHA256";
    private static final String VERSION = "v1";
    private static final int MAX_TOKEN_LENGTH = 256;
    private static final Duration DEFAULT_LIFETIME = Duration.ofHours(24);
    private static final Duration MAX_LIFETIME = Duration.ofDays(7);
    private final byte[] secret;
    private final Clock clock;
    private final Duration lifetime;

    public JobTokenService(String secret) {
        this(secret, Clock.systemUTC(), DEFAULT_LIFETIME);
    }

    public JobTokenService(String secret, Clock clock, Duration lifetime) {
        this.secret = Objects.requireNonNull(secret, "secret").getBytes(StandardCharsets.UTF_8);
        if (this.secret.length == 0) {
            throw new IllegalArgumentException("secret must not be empty");
        }
        this.clock = Objects.requireNonNull(clock, "clock");
        this.lifetime = Objects.requireNonNull(lifetime, "lifetime");
        if (lifetime.isZero() || lifetime.isNegative() || lifetime.compareTo(MAX_LIFETIME) > 0) {
            throw new IllegalArgumentException("lifetime must be positive and at most 7 days");
        }
    }

    public String issue(QueryJob job) {
        Objects.requireNonNull(job, "job");
        String payload = VERSION + "." + job.queryId() + "." + job.attempt() + "."
                + clock.instant().plus(lifetime).getEpochSecond();
        return payload + "." + Base64.getUrlEncoder().withoutPadding().encodeToString(signature(payload));
    }

    public boolean verifies(QueryJob job, String token) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(token, "token");
        if (token.isEmpty() || token.length() > MAX_TOKEN_LENGTH || !isVisibleAscii(token)) {
            return false;
        }
        String[] fields = token.split("\\.", -1);
        if (fields.length != 5 || !VERSION.equals(fields[0])) {
            return false;
        }
        try {
            UUID queryId = UUID.fromString(fields[1]);
            int attempt = Integer.parseInt(fields[2]);
            long expiresAt = Long.parseLong(fields[3]);
            byte[] suppliedSignature = Base64.getUrlDecoder().decode(fields[4]);
            String payload = String.join(".", fields[0], fields[1], fields[2], fields[3]);
            boolean signatureMatches = MessageDigest.isEqual(signature(payload), suppliedSignature);
            return attempt >= 0
                    && job.queryId().equals(queryId)
                    && job.attempt() == attempt
                    && Instant.ofEpochSecond(expiresAt).isAfter(clock.instant())
                    && signatureMatches;
        } catch (IllegalArgumentException | DateTimeException failure) {
            return false;
        }
    }

    private byte[] signature(String payload) {
        try {
            Mac mac = Mac.getInstance(HMAC_SHA_256);
            mac.init(new SecretKeySpec(secret, HMAC_SHA_256));
            return mac.doFinal(payload.getBytes(StandardCharsets.US_ASCII));
        } catch (Exception exception) {
            throw new IllegalStateException("Unable to sign job token", exception);
        }
    }

    private static boolean isVisibleAscii(String token) {
        for (int index = 0; index < token.length(); index++) {
            char character = token.charAt(index);
            if (character < 0x21 || character > 0x7e) {
                return false;
            }
        }
        return true;
    }
}
