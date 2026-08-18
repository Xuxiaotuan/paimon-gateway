package com.company.paimon.gateway.result;

import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryStatus;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/** Holds validated export metadata and issues short-lived, signed download grants. */
public final class ResultAccessService {

    private final Path resultRoot;
    private final Clock clock;
    private final Duration lifetime;
    private final byte[] signingSecret;
    private final Map<ResultIdentity, StoredResult> results = new ConcurrentHashMap<>();

    public ResultAccessService(Path resultRoot, Clock clock, Duration lifetime, String signingSecret) {
        this.resultRoot = Objects.requireNonNull(resultRoot, "resultRoot").toAbsolutePath().normalize();
        this.clock = Objects.requireNonNull(clock, "clock");
        this.lifetime = Objects.requireNonNull(lifetime, "lifetime");
        if (lifetime.isNegative() || lifetime.isZero()) {
            throw new IllegalArgumentException("lifetime must be positive");
        }
        if (signingSecret == null || signingSecret.isBlank()) {
            throw new IllegalArgumentException("signingSecret must not be blank");
        }
        this.signingSecret = signingSecret.getBytes(StandardCharsets.UTF_8);
    }

    public ResultMetadata recordCompleted(QueryJob job, Path output) {
        Objects.requireNonNull(job, "job");
        if (job.status() != QueryStatus.FINISHED) {
            throw new IllegalStateException("Only finished jobs can publish results");
        }
        Path validatedOutput = validatedOutput(job, output);
        try {
            long size = Files.size(validatedOutput);
            if (size == 0) {
                throw new IllegalArgumentException("output must not be empty");
            }
            Instant expiresAt = clock.instant().plus(lifetime);
            ResultMetadata metadata = new ResultMetadata(job.queryId(), job.attempt(), validatedOutput, size,
                    sha256(validatedOutput), expiresAt);
            results.put(new ResultIdentity(job.queryId(), job.attempt()), new StoredResult(metadata, job.tenantId(), job.requesterId()));
            return metadata;
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to validate export output", exception);
        }
    }

    public DownloadGrant authorizeDownload(UUID queryId, int attempt, String tenantId, String requesterId) {
        StoredResult stored = current(queryId, attempt);
        if (!stored.tenantId.equals(tenantId) || !stored.requesterId.equals(requesterId)) {
            throw new SecurityException("Result access is not authorized");
        }
        Instant expiresAt = clock.instant().plus(lifetime);
        String payload = queryId + ":" + attempt + ":" + expiresAt.toEpochMilli();
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString((payload + ":" + sign(payload)).getBytes(StandardCharsets.UTF_8));
        return new DownloadGrant(URI.create("result://download?token=" + URLEncoder.encode(token, StandardCharsets.UTF_8)), expiresAt);
    }

    public Path download(URI url) {
        Objects.requireNonNull(url, "url");
        String token = url.getQuery() == null ? null : url.getQuery().replaceFirst("^token=", "");
        if (token == null || token.isBlank()) {
            throw new SecurityException("Invalid download URL");
        }
        String[] fields = new String(Base64.getUrlDecoder().decode(token), StandardCharsets.UTF_8).split(":", 4);
        if (fields.length != 4) {
            throw new SecurityException("Invalid download URL");
        }
        String payload = fields[0] + ":" + fields[1] + ":" + fields[2];
        if (!MessageDigest.isEqual(sign(payload).getBytes(StandardCharsets.UTF_8), fields[3].getBytes(StandardCharsets.UTF_8))) {
            throw new SecurityException("Invalid download URL");
        }
        Instant expiresAt = Instant.ofEpochMilli(Long.parseLong(fields[2]));
        if (!clock.instant().isBefore(expiresAt)) {
            throw new SecurityException("Download URL has expired");
        }
        return current(UUID.fromString(fields[0]), Integer.parseInt(fields[1])).metadata.output();
    }

    public void revoke(UUID queryId, int attempt) {
        results.remove(new ResultIdentity(queryId, attempt));
    }

    private StoredResult current(UUID queryId, int attempt) {
        StoredResult stored = results.get(new ResultIdentity(Objects.requireNonNull(queryId, "queryId"), attempt));
        if (stored == null || !clock.instant().isBefore(stored.metadata.expiresAt())) {
            results.remove(new ResultIdentity(queryId, attempt));
            throw new IllegalStateException("Result is unavailable");
        }
        return stored;
    }

    private Path validatedOutput(QueryJob job, Path output) {
        Path expectedDirectory = resultRoot.resolve(new ResultPathFactory().resultPath(job.tenantId(), job.queryId(), job.attempt())).normalize();
        Path normalizedOutput = Objects.requireNonNull(output, "output").toAbsolutePath().normalize();
        if (!expectedDirectory.startsWith(resultRoot) || !normalizedOutput.startsWith(expectedDirectory)
                || !Files.isRegularFile(normalizedOutput)) {
            throw new IllegalArgumentException("output must be a regular file in the task result prefix");
        }
        return normalizedOutput;
    }

    private String sha256(Path output) throws IOException {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(output));
            StringBuilder hex = new StringBuilder(digest.length * 2);
            for (byte value : digest) {
                hex.append(String.format("%02x", value));
            }
            return hex.toString();
        } catch (GeneralSecurityException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private String sign(String payload) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(signingSecret, "HmacSHA256"));
            return Base64.getUrlEncoder().withoutPadding().encodeToString(mac.doFinal(payload.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException exception) {
            throw new IllegalStateException("Unable to sign download URL", exception);
        }
    }

    public record ResultMetadata(UUID queryId, int attempt, Path output, long size, String checksum, Instant expiresAt) {
    }

    public record DownloadGrant(URI url, Instant expiresAt) {
    }

    private record ResultIdentity(UUID queryId, int attempt) {
    }

    private record StoredResult(ResultMetadata metadata, String tenantId, String requesterId) {
    }
}
