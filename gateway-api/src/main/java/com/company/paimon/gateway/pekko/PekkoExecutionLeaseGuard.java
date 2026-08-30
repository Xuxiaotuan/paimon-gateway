package com.company.paimon.gateway.pekko;

import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.job.QueryJobStore;

import java.util.Objects;

/** Rejects startup states that cannot be recovered safely across a rolling upgrade. */
public final class PekkoExecutionLeaseGuard {

    public PekkoExecutionLeaseGuard(QueryJobStore store, boolean pekkoEnabled) {
        Objects.requireNonNull(store, "store");
        if (!pekkoEnabled && store.hasActiveExecutionJobs(ExecutionBackend.PEKKO)) {
            throw new IllegalStateException(
                    "Pekko is disabled while active PEKKO work exists; enable Pekko until historical attempts drain");
        }
        if (pekkoEnabled && store.hasOwnerlessActiveExecutionJobs(ExecutionBackend.PEKKO)) {
            throw new IllegalStateException(
                    "Detected ownerless active PEKKO work; stop submissions and drain or perform controlled disposition before startup");
        }
    }
}
