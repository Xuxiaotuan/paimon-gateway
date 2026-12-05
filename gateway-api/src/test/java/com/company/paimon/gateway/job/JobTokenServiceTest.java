package com.company.paimon.gateway.job;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobTokenServiceTest {

    private static final Instant NOW = Instant.parse("2026-08-20T04:00:00Z");
    private static final String SECRET = "task-7a-job-token-secret";

    @Test
    void tokenIsVersionedBoundToJobAndExpiresAtTheExactBoundary() {
        MutableClock clock = new MutableClock(NOW);
        JobTokenService tokens = new JobTokenService(SECRET, clock, Duration.ofHours(24));
        QueryJob job = job(UUID.fromString("9a2c5b10-0e71-4b6d-8f38-76c60a514a08"), 2);

        String token = tokens.issue(job);

        assertThat(token).startsWith("v1.9a2c5b10-0e71-4b6d-8f38-76c60a514a08.2.");
        assertThat(tokens.verifies(job, token)).isTrue();
        assertThat(tokens.verifies(job(job.queryId(), 3), token)).isFalse();
        assertThat(tokens.verifies(job(UUID.randomUUID(), 2), token)).isFalse();

        clock.advance(Duration.ofHours(24).minusSeconds(1));
        assertThat(tokens.verifies(job, token)).isTrue();
        clock.advance(Duration.ofSeconds(1));
        assertThat(tokens.verifies(job, token)).isFalse();
    }

    @Test
    void rejectsWrongVersionSignatureMalformedAndOversizedTokensWithoutLeakingThem() {
        JobTokenService tokens = new JobTokenService(
                SECRET, Clock.fixed(NOW, ZoneOffset.UTC), Duration.ofHours(24));
        QueryJob job = job(UUID.fromString("6cf9c9e8-d6d7-4ac0-b15c-da68dc15f75b"), 0);
        String valid = tokens.issue(job);
        String wrongVersion = "v2" + valid.substring(2);
        String wrongSignature = valid.substring(0, valid.length() - 1)
                + (valid.endsWith("A") ? "B" : "A");
        String sentinel = "secret-token-sentinel";

        assertThat(tokens.verifies(job, wrongVersion)).isFalse();
        assertThat(tokens.verifies(job, wrongSignature)).isFalse();
        assertThat(tokens.verifies(job, "v1.bad.0.1.bad")).isFalse();
        assertThat(tokens.verifies(job,
                "v1.6cf9c9e8-d6d7-4ac0-b15c-da68dc15f75b.0.9223372036854775807."
                        + "A".repeat(43)))
                .isFalse();
        assertThat(tokens.verifies(job, "x".repeat(300))).isFalse();
        assertThat(tokens.verifies(job, sentinel + "\u0000")).isFalse();
        assertThatCode(() -> tokens.verifies(job, sentinel)).doesNotThrowAnyException();
        assertThatThrownBy(() -> tokens.verifies(job, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("token")
                .hasMessageNotContaining(sentinel);
    }

    @Test
    void validatesConfiguredLifetime() {
        Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);

        assertThatThrownBy(() -> new JobTokenService(SECRET, clock, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("lifetime");
        assertThatThrownBy(() -> new JobTokenService(SECRET, clock, Duration.ofDays(7).plusSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("lifetime");
    }

    private static QueryJob job(UUID queryId, int attempt) {
        return new QueryJob(queryId, attempt, QueryStatus.SUBMITTED, "PREVIEW", "requester", "tenant", "{}",
                "sales", "reporting", "SELECT id FROM orders", null, NOW, NOW);
    }

    private static final class MutableClock extends Clock {
        private Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        private void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
