package com.company.paimon.gateway.job;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryCallbackTest {

    @Test
    void finishedCallbackRequiresResultPathAndFormat() {
        assertThatThrownBy(() -> new QueryCallback(
                UUID.randomUUID(), 0, UUID.randomUUID(), QueryStatus.FINISHED, "job-token"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("FINISHED callback requires resultPath and resultFormat");
    }

    @Test
    void nonFinishedCallbackRejectsResultFields() {
        assertThatThrownBy(() -> new QueryCallback(
                UUID.randomUUID(), 0, UUID.randomUUID(), QueryStatus.RUNNING, "job-token",
                URI.create("file:///results/data.csv"), "CSV"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Only FINISHED callbacks may include resultPath and resultFormat");

        assertThatThrownBy(() -> new QueryCallback(
                UUID.randomUUID(), 0, UUID.randomUUID(), QueryStatus.RUNNING, "job-token",
                null, ""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Only FINISHED callbacks may include resultPath and resultFormat");
    }
}
