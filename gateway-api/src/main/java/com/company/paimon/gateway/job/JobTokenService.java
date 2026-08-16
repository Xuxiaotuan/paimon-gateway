package com.company.paimon.gateway.job;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Objects;

public final class JobTokenService {

    private static final String HMAC_SHA_256 = "HmacSHA256";
    private final byte[] secret;

    public JobTokenService(String secret) {
        this.secret = Objects.requireNonNull(secret, "secret").getBytes(StandardCharsets.UTF_8);
        if (this.secret.length == 0) {
            throw new IllegalArgumentException("secret must not be empty");
        }
    }

    public String issue(QueryJob job) {
        return signature(job.queryId().toString() + ":" + job.attempt());
    }

    public boolean verifies(QueryJob job, String token) {
        Objects.requireNonNull(token, "token");
        return MessageDigest.isEqual(
                issue(job).getBytes(StandardCharsets.US_ASCII),
                token.getBytes(StandardCharsets.US_ASCII));
    }

    private String signature(String payload) {
        try {
            Mac mac = Mac.getInstance(HMAC_SHA_256);
            mac.init(new SecretKeySpec(secret, HMAC_SHA_256));
            return HexFormat.of().formatHex(mac.doFinal(payload.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception exception) {
            throw new IllegalStateException("Unable to sign job token", exception);
        }
    }
}
