package com.company.paimon.gateway.result;

import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryStatus;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import static com.company.paimon.gateway.result.QueryResultRepository.ResultKey;
import static com.company.paimon.gateway.result.QueryResultRepository.ResultRecord;

/** Validates shared-file outputs and issues revocable, short-lived download grants. */
public final class ResultAccessService {

    private final ResultPathFactory resultPaths;
    private final QueryResultRepository results;
    private final Clock clock;
    private final Duration lifetime;
    private final byte[] signingSecret;
    private final URI downloadBaseUri;

    public ResultAccessService(
            ResultPathFactory resultPaths,
            QueryResultRepository results,
            Clock clock,
            Duration lifetime,
            String signingSecret,
            URI downloadBaseUri) {
        this.resultPaths = Objects.requireNonNull(resultPaths, "resultPaths");
        this.results = Objects.requireNonNull(results, "results");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.lifetime = Objects.requireNonNull(lifetime, "lifetime");
        if (lifetime.isNegative() || lifetime.isZero()) {
            throw new IllegalArgumentException("lifetime must be positive");
        }
        if (signingSecret == null || signingSecret.isBlank()) {
            throw new IllegalArgumentException("signingSecret must not be blank");
        }
        this.signingSecret = signingSecret.getBytes(StandardCharsets.UTF_8);
        this.downloadBaseUri = Objects.requireNonNull(downloadBaseUri, "downloadBaseUri");
        if (!downloadBaseUri.isAbsolute() || downloadBaseUri.getQuery() != null || downloadBaseUri.getFragment() != null) {
            throw new IllegalArgumentException("downloadBaseUri must be an absolute URI without query or fragment");
        }
    }

    public ResultMetadata recordCompleted(QueryJob job, URI output, String format) {
        Objects.requireNonNull(job, "job");
        if (job.status() != QueryStatus.FINISHED) {
            throw new IllegalStateException("Only finished jobs can publish results");
        }
        String normalizedFormat = normalizeFormat(format);
        Path validatedOutput = validatedOutput(job, output, normalizedFormat);
        try {
            long size = Files.size(validatedOutput);
            if (size == 0) {
                throw new IllegalArgumentException("output must not be empty");
            }
            Instant now = clock.instant();
            ResultRecord record = new ResultRecord(
                    job.queryId(), job.attempt(), job.tenantId(), job.requesterId(), normalizedFormat,
                    output, size, sha256(validatedOutput), now.plus(lifetime), now);
            return metadata(results.save(record));
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to validate export output", exception);
        }
    }

    public DownloadGrant authorizeDownload(UUID queryId, int attempt, String tenantId, String requesterId) {
        ResultRecord stored = current(queryId, attempt);
        if (!stored.tenantId().equals(tenantId) || !stored.requesterId().equals(requesterId)) {
            throw new SecurityException("Result access is not authorized");
        }
        Instant expiresAt = earlier(clock.instant().plus(lifetime), stored.expiresAt());
        String payload = queryId + ":" + attempt + ":" + expiresAt.toEpochMilli();
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(
                (payload + ":" + sign(payload)).getBytes(StandardCharsets.UTF_8));
        return new DownloadGrant(URI.create(downloadBaseUri + "?token=" + token), expiresAt);
    }

    public ValidatedDownload download(URI url) {
        Objects.requireNonNull(url, "url");
        String token = token(url);
        try {
            String[] fields = new String(Base64.getUrlDecoder().decode(token), StandardCharsets.UTF_8).split(":", 4);
            if (fields.length != 4) {
                throw invalidUrl();
            }
            String payload = fields[0] + ":" + fields[1] + ":" + fields[2];
            if (!MessageDigest.isEqual(
                    sign(payload).getBytes(StandardCharsets.UTF_8), fields[3].getBytes(StandardCharsets.UTF_8))) {
                throw invalidUrl();
            }
            Instant expiresAt = Instant.ofEpochMilli(Long.parseLong(fields[2]));
            if (!clock.instant().isBefore(expiresAt)) {
                throw new SecurityException("Download URL has expired");
            }
            ResultRecord result = current(UUID.fromString(fields[0]), Integer.parseInt(fields[1]));
            Path output = validatedStoredOutput(result);
            if (Files.size(output) != result.size()
                    || !MessageDigest.isEqual(
                            sha256(output).getBytes(StandardCharsets.UTF_8),
                            result.checksum().getBytes(StandardCharsets.UTF_8))) {
                throw new IllegalStateException("Result is unavailable");
            }
            return new ValidatedDownload(
                    output,
                    result.queryId(),
                    result.attempt(),
                    result.tenantId(),
                    result.requesterId(),
                    result.size());
        } catch (SecurityException | IllegalStateException failure) {
            throw failure;
        } catch (IOException failure) {
            throw new IllegalStateException("Result is unavailable", failure);
        } catch (IllegalArgumentException failure) {
            throw invalidUrl();
        }
    }

    public void revoke(UUID queryId, int attempt) {
        results.revoke(Objects.requireNonNull(queryId, "queryId"), attempt, clock.instant());
    }

    public boolean isDownloadable(UUID queryId, int attempt) {
        return results.findCurrent(Objects.requireNonNull(queryId, "queryId"), attempt, clock.instant())
                .map(ResultRecord::resultUri)
                .filter(uri -> "file".equals(uri.getScheme()))
                .map(Path::of)
                .filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
                .isPresent();
    }

    public Set<ResultKey> downloadableCandidates(Set<ResultKey> queries) {
        return results.findCurrent(Objects.requireNonNull(queries, "queries"), clock.instant());
    }

    public record ValidatedDownload(
            Path output,
            UUID queryId,
            int attempt,
            String tenantId,
            String requesterId,
            long size) {

        public ValidatedDownload {
            Objects.requireNonNull(output, "output");
            Objects.requireNonNull(queryId, "queryId");
            if (attempt < 0) {
                throw new IllegalArgumentException("attempt must not be negative");
            }
            if (tenantId == null || tenantId.isBlank()) {
                throw new IllegalArgumentException("tenantId must not be blank");
            }
            if (requesterId == null || requesterId.isBlank()) {
                throw new IllegalArgumentException("requesterId must not be blank");
            }
            if (size <= 0) {
                throw new IllegalArgumentException("size must be positive");
            }
        }
    }

    private ResultRecord current(UUID queryId, int attempt) {
        return results.findCurrent(Objects.requireNonNull(queryId, "queryId"), attempt, clock.instant())
                .orElseThrow(() -> new IllegalStateException("Result is unavailable"));
    }

    private Path validatedOutput(QueryJob job, URI output, String format) {
        Objects.requireNonNull(output, "output");
        if (!"file".equals(output.getScheme())) {
            throw new IllegalArgumentException("output must match the issued result URI contract");
        }
        URI prefix = URI.create(resultPaths.resultPath(job.tenantId(), job.queryId(), job.attempt()));
        URI expected = prefix.resolve(fileName(job.intent(), format));
        if (!expected.equals(output)) {
            throw new IllegalArgumentException("output must match the issued result URI contract");
        }
        Path normalizedOutput = Path.of(output).toAbsolutePath().normalize();
        Path expectedDirectory = Path.of(prefix).toAbsolutePath().normalize();
        if (!normalizedOutput.startsWith(expectedDirectory) || !Files.isRegularFile(normalizedOutput)) {
            throw new IllegalArgumentException("output must match the issued result URI contract");
        }
        return normalizedOutput;
    }

    private Path validatedStoredOutput(ResultRecord result) {
        URI resultUri = result.resultUri();
        if (!"file".equals(resultUri.getScheme())) {
            throw new IllegalStateException("Result is unavailable");
        }
        Path base = Path.of(resultPaths.baseUri()).toAbsolutePath().normalize();
        Path expected = Path.of(URI.create(resultPaths.resultPath(
                        result.tenantId(), result.queryId(), result.attempt())))
                .resolve(storedFileName(result.format()))
                .toAbsolutePath()
                .normalize();
        Path output = Path.of(resultUri).toAbsolutePath().normalize();
        if (!output.equals(expected) || !output.startsWith(base) || hasSymbolicLinkBelow(base, output)
                || !Files.isRegularFile(output, LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalStateException("Result is unavailable");
        }
        return output;
    }

    private static boolean hasSymbolicLinkBelow(Path base, Path output) {
        Path current = base;
        for (Path component : base.relativize(output)) {
            current = current.resolve(component);
            if (Files.isSymbolicLink(current)) {
                return true;
            }
        }
        return false;
    }

    private static String storedFileName(String format) {
        return switch (format) {
            case "CSV" -> "data.csv";
            case "PARQUET" -> "data.parquet";
            case "JSON" -> "data.json";
            default -> throw new IllegalStateException("Result is unavailable");
        };
    }

    private static String fileName(String intent, String format) {
        if ("PREVIEW".equals(intent) || "RUNTIME_METADATA".equals(intent)) {
            return "data.json";
        }
        return switch (format) {
            case "CSV" -> "data.csv";
            case "PARQUET" -> "data.parquet";
            default -> throw new IllegalArgumentException("Unsupported result format: " + format);
        };
    }

    private static String normalizeFormat(String format) {
        if (format == null || format.isBlank()) {
            throw new IllegalArgumentException("format must not be blank");
        }
        String normalized = format.toUpperCase(Locale.ROOT);
        if (!normalized.equals("CSV") && !normalized.equals("PARQUET") && !normalized.equals("JSON")) {
            throw new IllegalArgumentException("Unsupported result format: " + format);
        }
        return normalized;
    }

    private String sha256(Path output) throws IOException {
        try (InputStream input = Files.newInputStream(output)) {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] buffer = new byte[8192];
            int read;
            while ((read = input.read(buffer)) != -1) {
                digest.update(buffer, 0, read);
            }
            return java.util.HexFormat.of().formatHex(digest.digest());
        } catch (GeneralSecurityException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private String sign(String payload) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(signingSecret, "HmacSHA256"));
            return Base64.getUrlEncoder().withoutPadding().encodeToString(
                    mac.doFinal(payload.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException exception) {
            throw new IllegalStateException("Unable to sign download URL", exception);
        }
    }

    private static String token(URI url) {
        String query = url.getRawQuery();
        if (query == null || !query.startsWith("token=") || query.indexOf('&') >= 0) {
            throw invalidUrl();
        }
        String token = query.substring("token=".length());
        if (token.isBlank()) {
            throw invalidUrl();
        }
        return token;
    }

    private static SecurityException invalidUrl() {
        return new SecurityException("Invalid download URL");
    }

    private static Instant earlier(Instant first, Instant second) {
        return first.isBefore(second) ? first : second;
    }

    private static ResultMetadata metadata(ResultRecord record) {
        return new ResultMetadata(
                record.queryId(), record.attempt(), record.format(), record.resultUri(), record.size(),
                record.checksum(), record.expiresAt());
    }

    public record ResultMetadata(
            UUID queryId, int attempt, String format, URI resultUri, long size, String checksum, Instant expiresAt) {
    }

    public record DownloadGrant(URI url, Instant expiresAt) {
    }
}
