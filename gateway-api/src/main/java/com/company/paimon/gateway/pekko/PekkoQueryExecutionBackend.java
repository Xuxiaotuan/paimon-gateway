package com.company.paimon.gateway.pekko;

import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.execution.OwnedQueryExecutionEventResult;
import com.company.paimon.gateway.execution.QueryExecutionBackend;
import com.company.paimon.gateway.execution.QueryExecutionEventService;
import com.company.paimon.gateway.job.QueryCallback;
import com.company.paimon.gateway.job.QueryJob;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.QueryJobTransitionResult;
import com.company.paimon.gateway.job.QueryStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public final class PekkoQueryExecutionBackend implements QueryExecutionBackend, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(PekkoQueryExecutionBackend.class);
    private static final String QUERY_PATH = "/internal/v1/queries";
    private static final long MAX_ERROR_BYTES = 65_536;

    private final HttpClient client;
    private final URI submitUri;
    private final String authorization;
    private final Duration timeout;
    private final long timeoutMillis;
    private final PekkoQueryProtocol protocol;
    private final PekkoResultPublisher publisher;
    private final QueryExecutionEventService events;
    private final QueryJobStore store;
    private final String processOwner;
    private final Duration leaseDuration;
    private final long renewIntervalMillis;
    private final ExecutorService copyExecutor;
    private final ExecutorService controlExecutor;
    private final ExecutorService eventExecutor;
    private final ScheduledExecutorService operationTimerScheduler;
    private final ScheduledExecutorService terminalRetryScheduler;
    private final ScheduledExecutorService leaseScheduler;
    private final int terminalDeliveryAttempts;
    private final long terminalRetryDelayMillis;
    private final ConcurrentHashMap<QueryIdentity, ActiveOperation> active = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    public PekkoQueryExecutionBackend(
            HttpClient client,
            URI baseUri,
            String serviceToken,
            Duration timeout,
            PekkoQueryProtocol protocol,
            PekkoResultPublisher publisher,
            QueryExecutionEventService events,
            QueryJobStore store,
            String processOwner,
            Duration leaseDuration,
            Duration renewInterval,
            ExecutorService copyExecutor,
            ExecutorService controlExecutor,
            ExecutorService eventExecutor,
            ScheduledExecutorService operationTimerScheduler,
            ScheduledExecutorService terminalRetryScheduler,
            ScheduledExecutorService leaseScheduler,
            int terminalDeliveryAttempts,
            Duration terminalRetryDelay) {
        this(client, baseUri, serviceToken, timeout, protocol, publisher, events, store,
                processOwner, leaseDuration, renewInterval, copyExecutor, controlExecutor, eventExecutor,
                operationTimerScheduler,
                terminalRetryScheduler, leaseScheduler, terminalDeliveryAttempts,
                terminalRetryDelay, true);
    }

    PekkoQueryExecutionBackend(
            HttpClient client,
            URI baseUri,
            String serviceToken,
            Duration timeout,
            PekkoQueryProtocol protocol,
            PekkoResultPublisher publisher,
            QueryExecutionEventService events,
            QueryJobStore store,
            String processOwner,
            Duration leaseDuration,
            Duration renewInterval,
            ExecutorService copyExecutor,
            ExecutorService controlExecutor,
            ExecutorService eventExecutor,
            ScheduledExecutorService operationTimerScheduler,
            ScheduledExecutorService terminalRetryScheduler,
            ScheduledExecutorService leaseScheduler,
            int terminalDeliveryAttempts,
            Duration terminalRetryDelay,
            boolean enforceProductionMinimums) {
        this.client = Objects.requireNonNull(client, "client");
        URI validatedBase = validatedBaseUri(baseUri);
        this.submitUri = endpoint(validatedBase, QUERY_PATH);
        this.authorization = "Bearer " + validatedToken(serviceToken);
        this.timeout = Objects.requireNonNull(timeout, "timeout");
        try {
            this.timeoutMillis = timeout.toMillis();
        } catch (ArithmeticException invalidTimeout) {
            throw new IllegalArgumentException("timeout must be positive and representable in milliseconds");
        }
        if (timeout.isNegative() || timeout.isZero() || timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeout must be positive and representable in milliseconds");
        }
        this.protocol = Objects.requireNonNull(protocol, "protocol");
        this.publisher = Objects.requireNonNull(publisher, "publisher");
        this.events = Objects.requireNonNull(events, "events");
        this.store = Objects.requireNonNull(store, "store");
        this.processOwner = validatedOwner(processOwner);
        this.leaseDuration = requirePositive(leaseDuration, "leaseDuration");
        toPositiveMillis(this.leaseDuration, "leaseDuration");
        if (enforceProductionMinimums && this.leaseDuration.compareTo(Duration.ofSeconds(5)) < 0) {
            throw new IllegalArgumentException("leaseDuration must be at least 5 seconds");
        }
        Duration requiredRenewInterval = requirePositive(renewInterval, "renewInterval");
        if (requiredRenewInterval.compareTo(this.leaseDuration.dividedBy(3)) >= 0) {
            throw new IllegalArgumentException("renewInterval must be less than one third of leaseDuration");
        }
        this.renewIntervalMillis = toPositiveMillis(requiredRenewInterval, "renewInterval");
        this.copyExecutor = Objects.requireNonNull(copyExecutor, "copyExecutor");
        this.controlExecutor = Objects.requireNonNull(controlExecutor, "controlExecutor");
        this.eventExecutor = Objects.requireNonNull(eventExecutor, "eventExecutor");
        this.operationTimerScheduler = Objects.requireNonNull(
                operationTimerScheduler, "operationTimerScheduler");
        this.terminalRetryScheduler = Objects.requireNonNull(
                terminalRetryScheduler, "terminalRetryScheduler");
        this.leaseScheduler = Objects.requireNonNull(leaseScheduler, "leaseScheduler");
        if (terminalDeliveryAttempts <= 0) {
            throw new IllegalArgumentException("terminalDeliveryAttempts must be positive");
        }
        this.terminalDeliveryAttempts = terminalDeliveryAttempts;
        Duration requiredRetryDelay = Objects.requireNonNull(terminalRetryDelay, "terminalRetryDelay");
        try {
            this.terminalRetryDelayMillis = requiredRetryDelay.toMillis();
        } catch (ArithmeticException invalidDelay) {
            throw new IllegalArgumentException("terminalRetryDelay must be positive and representable in milliseconds");
        }
        if (requiredRetryDelay.isNegative() || requiredRetryDelay.isZero() || terminalRetryDelayMillis <= 0) {
            throw new IllegalArgumentException("terminalRetryDelay must be positive and representable in milliseconds");
        }
    }

    @Override
    public ExecutionBackend type() {
        return ExecutionBackend.PEKKO;
    }

    int activeOperationCount() {
        return active.size();
    }

    @Override
    public void submit(QueryJob job, String resultPath, String jobToken) {
        if (closed.get()) {
            throw new IllegalStateException("Pekko query backend is closed");
        }
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(resultPath, "resultPath");
        if (jobToken == null || jobToken.isBlank()) {
            throw new IllegalArgumentException("jobToken must not be blank");
        }
        QueryIdentity identity = QueryIdentity.from(job);
        ActiveOperation operation = new ActiveOperation(identity, job, resultPath, jobToken);
        operation.localWork.whenComplete((outcome, failure) -> localWorkCompleted(operation, outcome, failure));
        if (active.putIfAbsent(identity, operation) != null) {
            return;
        }
        if (closed.get()) {
            operation.phase.compareAndSet(OperationPhase.ACTIVE, OperationPhase.CANCELLED);
            finish(operation);
            throw new IllegalStateException("Pekko query backend is closed");
        }
        try {
            if (!store.claimExecutionLease(job, processOwner, leaseDuration)) {
                finishWithoutLeaseMutation(operation);
                return;
            }
            operation.ownsLease.set(true);
            operation.installLeaseRenewal(leaseScheduler.scheduleWithFixedDelay(
                    () -> renewLease(operation), renewIntervalMillis, renewIntervalMillis, TimeUnit.MILLISECONDS));
            if (closed.get()) {
                operation.phase.compareAndSet(OperationPhase.ACTIVE, OperationPhase.CANCELLED);
                abandonForShutdown(operation);
                throw new IllegalStateException("Pekko query backend is closed");
            }
            HttpRequest request = HttpRequest.newBuilder(submitUri)
                    .timeout(timeout)
                    .header("Authorization", authorization)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(protocol.encode(job), StandardCharsets.UTF_8))
                    .build();
            CompletableFuture<HttpResponse<InputStream>> response = client.sendAsync(
                    request, HttpResponse.BodyHandlers.ofInputStream());
            operation.response(response);
            response.whenComplete((accepted, failure) -> dispatchResponse(operation, accepted, failure));
            operation.installTimeout(operationTimerScheduler.schedule(
                    () -> signalTimeout(operation), timeoutMillis, TimeUnit.MILLISECONDS));
        } catch (RuntimeException failure) {
            operation.phase.compareAndSet(OperationPhase.ACTIVE, OperationPhase.CANCELLED);
            operation.localWork.complete(LocalOutcome.failed());
            finish(operation);
            throw new IllegalStateException("Unable to submit Pekko query");
        }
    }

    @Override
    public void cancel(QueryJob job) {
        Objects.requireNonNull(job, "job");
        ActiveOperation operation = active.get(QueryIdentity.from(job));
        if (operation != null) {
        if (operation.phase.compareAndSet(OperationPhase.ACTIVE, OperationPhase.CANCELLED)) {
                cancel(operation.timeoutTask.getAndSet(null));
                cancel(operation.retryTask.getAndSet(null));
                operation.abortLocal();
                operation.completeIdleWork(QueryStatus.FAILED);
                operation.awaitLocalWork(timeoutMillis);
                discardPublished(operation);
                finish(operation);
            } else {
                operation.awaitCompletion(timeoutMillis);
            }
        }
        sendDelete(job);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        ActiveOperation[] operations = active.values().toArray(ActiveOperation[]::new);
        for (ActiveOperation operation : operations) {
            cancel(operation.leaseRenewalTask.getAndSet(null));
            if (operation.phase.compareAndSet(OperationPhase.ACTIVE, OperationPhase.CANCELLED)) {
                cancel(operation.timeoutTask.getAndSet(null));
                cancel(operation.retryTask.getAndSet(null));
                operation.abortLocal();
                operation.completeIdleWork(QueryStatus.FAILED);
                sendDeleteBestEffort(operation);
            }
        }
        for (ActiveOperation operation : operations) {
            if (operation.phase.get() == OperationPhase.CANCELLED) {
                operation.awaitLocalWork(remainingMillis(deadline));
                discardPublished(operation);
                operation.awaitDelete(remainingMillis(deadline));
                abandonForShutdown(operation);
                continue;
            }
            operation.awaitCompletion(remainingMillis(deadline));
            if (!operation.done.get()) {
                abandonForShutdown(operation);
            }
        }
    }

    private void dispatchResponse(
            ActiveOperation operation, HttpResponse<InputStream> response, Throwable failure) {
        submitControlReliably(() -> handleResponse(operation, response, failure));
    }

    private boolean submitCopy(Runnable work) {
        try {
            copyExecutor.execute(work);
            return true;
        } catch (RejectedExecutionException rejected) {
            return false;
        }
    }

    private boolean submitEvent(Runnable work) {
        try {
            eventExecutor.execute(work);
            return true;
        } catch (RejectedExecutionException rejected) {
            return false;
        }
    }

    private void submitControlReliably(Runnable work) {
        try {
            controlExecutor.execute(work);
        } catch (RejectedExecutionException rejected) {
            work.run();
        }
    }

    private void handleResponse(
            ActiveOperation operation, HttpResponse<InputStream> response, Throwable failure) {
        if (failure != null) {
            operation.localWork.complete(outcomeFor(failure));
            return;
        }
        InputStream body = response.body();
        operation.body.set(body);
        OperationPhase phase = operation.phase.get();
        if (phase != OperationPhase.ACTIVE) {
            close(body);
            operation.body.compareAndSet(body, null);
            operation.localWork.complete(phase == OperationPhase.TIMED_OUT
                    ? LocalOutcome.timedOut() : LocalOutcome.failed());
            return;
        }
        if (response.statusCode() != 200) {
            scheduleNonSuccessRead(operation, response.statusCode(), body);
            return;
        }
        operation.accepted.set(true);
        submitEventReliably(operation, () -> deliverRunning(operation, 1));
    }

    private void scheduleNonSuccessRead(ActiveOperation operation, int statusCode, InputStream body) {
        if (operation.phase.get() != OperationPhase.ACTIVE
                || !operation.copyScheduled.compareAndSet(false, true)) {
            return;
        }
        if (!submitCopy(() -> {
            operation.copyStarted.set(true);
            QueryStatus outcome = statusCode == 504 ? QueryStatus.TIMEOUT : QueryStatus.FAILED;
            try {
                PekkoQueryProtocol.QueryError error = protocol.decodeError(body, MAX_ERROR_BYTES);
                if ("TIMEOUT".equals(error.code())) {
                    outcome = QueryStatus.TIMEOUT;
                }
            } catch (RuntimeException invalidError) {
                // The HTTP status still maps to a stable, non-sensitive local outcome.
            } finally {
                close(body);
                operation.body.compareAndSet(body, null);
            }
            operation.localWork.complete(new LocalOutcome(outcome, null));
        })) {
            operation.copyScheduled.set(false);
            scheduleCopyRetry(operation, () -> scheduleNonSuccessRead(operation, statusCode, body));
        }
    }

    private void deliverRunning(ActiveOperation operation, int attempt) {
        if (!operation.runningInFlight.compareAndSet(false, true)) {
            return;
        }
        if (operation.phase.get() != OperationPhase.ACTIVE) {
            operation.runningInFlight.set(false);
            operation.completeIdleWork(QueryStatus.TIMEOUT);
            return;
        }
        try {
            QueryJobTransitionResult result = applyEvent(
                    operation, callback(operation, QueryStatus.RUNNING, null));
            if (result.job().status() == QueryStatus.RUNNING
                    && operation.phase.get() == OperationPhase.ACTIVE) {
                scheduleCopy(operation, operation.body.get());
            } else if (result.job().status().isTerminal()) {
                resolveAuthoritativeTerminal(operation);
            } else {
                throw new IllegalStateException("RUNNING event did not establish an authoritative state");
            }
        } catch (OwnershipLostException fenced) {
            return;
        } catch (RuntimeException failure) {
            LOG.warn("Pekko RUNNING event delivery failed for query {}/{} ({}, attempt {})",
                    operation.job.queryId(), operation.job.attempt(),
                    failure.getClass().getSimpleName(), attempt);
            if (operation.phase.get() == OperationPhase.ACTIVE && attempt < terminalDeliveryAttempts) {
                scheduleRunningRetry(operation, attempt + 1);
            } else if (operation.phase.compareAndSet(
                    OperationPhase.ACTIVE, OperationPhase.TERMINAL_DELIVERY)) {
                cancel(operation.timeoutTask.getAndSet(null));
                operation.localWork.complete(LocalOutcome.failed());
                submitAbortReliably(operation, QueryStatus.FAILED, true);
                deliverReliableTerminal(operation, QueryStatus.FAILED, 1);
            }
        } finally {
            operation.runningInFlight.set(false);
            OperationPhase phase = operation.phase.get();
            if (phase == OperationPhase.TIMED_OUT || phase == OperationPhase.CANCELLED) {
                operation.completeIdleWork(phase == OperationPhase.TIMED_OUT
                        ? QueryStatus.TIMEOUT : QueryStatus.FAILED);
            }
        }
    }

    private void scheduleRunningRetry(ActiveOperation operation, int attempt) {
        long delay = retryDelay(attempt - 1);
        try {
            operation.retryTask.set(terminalRetryScheduler.schedule(
                    () -> submitEventReliably(operation, () -> deliverRunning(operation, attempt)),
                    delay, TimeUnit.MILLISECONDS));
        } catch (RejectedExecutionException rejected) {
            abandonForNaturalExpiry(operation);
        }
    }

    private void scheduleCopy(ActiveOperation operation, InputStream body) {
        if (body == null || !operation.copyScheduled.compareAndSet(false, true)) {
            return;
        }
        try {
            Future<?> task = copyExecutor.submit(() -> {
                operation.copyStarted.set(true);
                try {
                    URI result = publisher.publish(
                            operation.job,
                            operation.resultPath,
                            body,
                            () -> operation.phase.get() != OperationPhase.ACTIVE);
                    operation.publishedResult.set(result);
                    if (operation.phase.get() == OperationPhase.ACTIVE) {
                        operation.localWork.complete(LocalOutcome.finished(result));
                    } else {
                        discardPublished(operation);
                        operation.localWork.complete(LocalOutcome.failed());
                    }
                } catch (RuntimeException failure) {
                    operation.localWork.complete(LocalOutcome.failed());
                }
            });
            operation.copyTask.set(task);
            if (operation.phase.get() != OperationPhase.ACTIVE) {
                operation.abortCopy();
            }
        } catch (RejectedExecutionException rejected) {
            operation.copyScheduled.set(false);
            scheduleCopyRetry(operation, () -> scheduleCopy(operation, body));
        }
    }

    private void scheduleCopyRetry(ActiveOperation operation, Runnable retry) {
        if (operation.phase.get() != OperationPhase.ACTIVE || operation.done.get()) {
            return;
        }
        try {
            operation.retryTask.set(terminalRetryScheduler.schedule(
                    retry,
                    Math.min(timeoutMillis, terminalRetryDelayMillis),
                    TimeUnit.MILLISECONDS));
        } catch (RejectedExecutionException rejected) {
            abandonForNaturalExpiry(operation);
        }
    }

    private void localWorkCompleted(
            ActiveOperation operation, LocalOutcome outcome, Throwable completionFailure) {
        LocalOutcome completed = completionFailure == null ? outcome : outcomeFor(completionFailure);
        if (completed == null) {
            completed = LocalOutcome.failed();
        }
        LocalOutcome resolved = completed;
        OperationPhase phase = operation.phase.get();
        if (phase == OperationPhase.TIMED_OUT) {
            completeTimedOutOperation(operation);
            return;
        }
        if (phase != OperationPhase.ACTIVE) {
            return;
        }
        if (resolved.status == QueryStatus.TIMEOUT) {
            if (operation.phase.compareAndSet(OperationPhase.ACTIVE, OperationPhase.TIMED_OUT)) {
                cancel(operation.leaseRenewalTask.getAndSet(null));
                submitAbortReliably(operation, QueryStatus.TIMEOUT, true);
                completeTimedOutOperation(operation);
            }
            return;
        }
        if (resolved.status == QueryStatus.FINISHED && resolved.result != null) {
            if (operation.phase.compareAndSet(OperationPhase.ACTIVE, OperationPhase.FINISHED_DELIVERY)) {
                cancel(operation.timeoutTask.getAndSet(null));
                submitEventReliably(operation, () -> deliverFinished(operation, resolved.result, 1));
            }
            return;
        }
        if (operation.phase.compareAndSet(OperationPhase.ACTIVE, OperationPhase.TERMINAL_DELIVERY)) {
            cancel(operation.timeoutTask.getAndSet(null));
            submitEventReliably(operation, () ->
                    deliverReliableTerminal(operation, QueryStatus.FAILED, 1));
        }
    }

    private void signalTimeout(ActiveOperation operation) {
        if (!operation.phase.compareAndSet(OperationPhase.ACTIVE, OperationPhase.TIMED_OUT)) {
            return;
        }
        cancel(operation.leaseRenewalTask.getAndSet(null));
        submitAbortReliably(operation, QueryStatus.TIMEOUT, true);
    }

    private void submitAbortReliably(
            ActiveOperation operation, QueryStatus idleStatus, boolean deleteRemote) {
        Runnable localAbort = () -> {
            operation.abortLocal();
            operation.completeIdleWork(idleStatus);
        };
        Runnable controlledAbort = () -> {
            localAbort.run();
            if (deleteRemote) {
                sendDeleteBestEffort(operation);
            }
        };
        try {
            controlExecutor.execute(controlledAbort);
        } catch (RejectedExecutionException rejected) {
            // Closing streams and cancelling futures are bounded local actions. Running them
            // here prevents a saturated or shutting-down control pool from losing the abort.
            localAbort.run();
        }
    }

    private void cancelTimeoutAndRetry(ActiveOperation operation) {
        cancel(operation.timeoutTask.getAndSet(null));
        cancel(operation.retryTask.getAndSet(null));
    }

    private void completeTimedOutOperation(ActiveOperation operation) {
        if (!operation.terminalWorkflowStarted.compareAndSet(false, true)) {
            return;
        }
        cancelTimeoutAndRetry(operation);
        discardPublishedThen(operation, () ->
                submitEventReliably(operation, () ->
                        deliverReliableTerminal(operation, QueryStatus.TIMEOUT, 1)));
    }

    private void deliverFinished(ActiveOperation operation, URI result, int attempt) {
        if (operation.phase.get() != OperationPhase.FINISHED_DELIVERY || operation.done.get()) {
            return;
        }
        try {
            QueryJobTransitionResult transition = applyEvent(
                    operation, callback(operation, QueryStatus.FINISHED, result));
            QueryStatus authoritative = transition.job().status();
            if (authoritative == QueryStatus.FINISHED) {
                operation.phase.compareAndSet(OperationPhase.FINISHED_DELIVERY, OperationPhase.COMPLETED);
                finishWithoutLeaseMutation(operation);
            } else if (authoritative.isTerminal()) {
                cancel(operation.leaseRenewalTask.getAndSet(null));
                discardPublishedThen(operation, () -> {
                    operation.phase.compareAndSet(OperationPhase.FINISHED_DELIVERY, OperationPhase.COMPLETED);
                    finishWithoutLeaseMutation(operation);
                });
            } else {
                throw new IllegalStateException("FINISHED event did not establish an authoritative terminal state");
            }
        } catch (OwnershipLostException fenced) {
            return;
        } catch (RuntimeException failure) {
            LOG.warn("Pekko FINISHED event delivery failed for query {}/{} ({}, attempt {})",
                    operation.job.queryId(), operation.job.attempt(),
                    failure.getClass().getSimpleName(), attempt);
            if (attempt < terminalDeliveryAttempts) {
                scheduleFinishedRetry(operation, result, attempt + 1);
            } else {
                discardPublishedThen(operation, () -> {
                    if (operation.phase.compareAndSet(
                            OperationPhase.FINISHED_DELIVERY, OperationPhase.TERMINAL_DELIVERY)) {
                        deliverReliableTerminal(operation, QueryStatus.FAILED, 1);
                    }
                });
            }
        }
    }

    private void scheduleFinishedRetry(ActiveOperation operation, URI result, int attempt) {
        try {
            operation.retryTask.set(terminalRetryScheduler.schedule(
                    () -> submitEventReliably(operation, () -> deliverFinished(operation, result, attempt)),
                    retryDelay(attempt - 1),
                    TimeUnit.MILLISECONDS));
        } catch (RejectedExecutionException shutdown) {
            abandonForNaturalExpiry(operation);
        }
    }

    private void deliverReliableTerminal(ActiveOperation operation, QueryStatus status, int attempt) {
        OperationPhase phase = operation.phase.get();
        if ((phase != OperationPhase.TERMINAL_DELIVERY && phase != OperationPhase.TIMED_OUT)
                || operation.done.get()) {
            return;
        }
        try {
            QueryJobTransitionResult transition = applyEvent(operation, callback(operation, status, null));
            if (!transition.job().status().isTerminal()) {
                throw new IllegalStateException("Terminal event did not establish an authoritative terminal state");
            }
            operation.phase.set(OperationPhase.COMPLETED);
            finishWithoutLeaseMutation(operation);
        } catch (OwnershipLostException fenced) {
            return;
        } catch (RuntimeException failure) {
            LOG.warn("Pekko {} event delivery retained for query {}/{} ({}, attempt {})",
                    status, operation.job.queryId(), operation.job.attempt(),
                    failure.getClass().getSimpleName(), attempt);
            if (!closed.get()) {
                scheduleReliableRetry(operation, status, attempt + 1);
            }
        }
    }

    private void scheduleReliableRetry(ActiveOperation operation, QueryStatus status, int attempt) {
        try {
            operation.retryTask.set(terminalRetryScheduler.schedule(
                    () -> submitEventReliably(operation, () ->
                            deliverReliableTerminal(operation, status, attempt)),
                    retryDelay(attempt - 1),
                    TimeUnit.MILLISECONDS));
        } catch (RejectedExecutionException shutdown) {
            abandonForNaturalExpiry(operation);
        }
    }

    private void submitEventReliably(ActiveOperation operation, Runnable work) {
        if (operation.done.get() || closed.get()) {
            abandonForNaturalExpiry(operation);
            return;
        }
        if (submitEvent(work)) {
            return;
        }
        try {
            operation.retryTask.set(terminalRetryScheduler.schedule(
                    () -> submitEventReliably(operation, work),
                    Math.min(timeoutMillis, terminalRetryDelayMillis),
                    TimeUnit.MILLISECONDS));
        } catch (RejectedExecutionException shutdown) {
            abandonForNaturalExpiry(operation);
        }
    }

    private QueryJobTransitionResult applyEvent(ActiveOperation operation, QueryCallback callback) {
        OwnedQueryExecutionEventResult owned = Objects.requireNonNull(
                events.applyOwned(callback, processOwner), "owned event result");
        if (owned.outcome() == OwnedQueryExecutionEventResult.Outcome.LOST_OWNERSHIP) {
            loseOwnership(operation);
            throw new OwnershipLostException();
        }
        QueryJobTransitionResult result = Objects.requireNonNull(
                owned.transition(), "event transition result");
        if (!result.job().queryId().equals(operation.job.queryId())
                || result.job().attempt() != operation.job.attempt()) {
            throw new IllegalStateException("Event service returned a different query identity");
        }
        return result;
    }

    private void resolveAuthoritativeTerminal(ActiveOperation operation) {
        if (!operation.phase.compareAndSet(OperationPhase.ACTIVE, OperationPhase.COMPLETED)) {
            return;
        }
        cancel(operation.timeoutTask.getAndSet(null));
        submitAbortReliably(operation, QueryStatus.FAILED, false);
        discardPublishedThen(operation, () -> finishWithoutLeaseMutation(operation));
    }

    private void renewLease(ActiveOperation operation) {
        OperationPhase phase = operation.phase.get();
        if (operation.done.get() || phase == OperationPhase.CANCELLED
                || phase == OperationPhase.COMPLETED || phase == OperationPhase.OWNERSHIP_LOST) {
            return;
        }
        try {
            if (store.renewExecutionLease(operation.job, processOwner, leaseDuration)) {
                return;
            }
            QueryStatus authoritative = store.find(
                    operation.job.queryId(), operation.job.attempt()).status();
            if (authoritative.isTerminal()) {
                resolveAuthoritativeLeaseTerminal(operation, authoritative);
                return;
            }
        } catch (RuntimeException failure) {
            LOG.warn("Pekko execution lease renewal failed for query {}/{} ({})",
                    operation.job.queryId(), operation.job.attempt(), failure.getClass().getSimpleName());
        }
        loseOwnership(operation);
    }

    private void resolveAuthoritativeLeaseTerminal(
            ActiveOperation operation, QueryStatus authoritative) {
        while (true) {
            OperationPhase phase = operation.phase.get();
            if (phase == OperationPhase.CANCELLED || phase == OperationPhase.COMPLETED
                    || phase == OperationPhase.OWNERSHIP_LOST) {
                return;
            }
            if (operation.phase.compareAndSet(phase, OperationPhase.COMPLETED)) {
                break;
            }
        }
        cancel(operation.timeoutTask.getAndSet(null));
        cancel(operation.retryTask.getAndSet(null));
        cancel(operation.leaseRenewalTask.getAndSet(null));
        submitAbortReliably(operation, QueryStatus.FAILED, false);
        if (authoritative == QueryStatus.FINISHED) {
            finishWithoutLeaseMutation(operation);
        } else {
            discardPublishedThen(operation, () -> finishWithoutLeaseMutation(operation));
        }
    }

    private void loseOwnership(ActiveOperation operation) {
        while (true) {
            OperationPhase phase = operation.phase.get();
            if (phase == OperationPhase.CANCELLED || phase == OperationPhase.COMPLETED
                    || phase == OperationPhase.OWNERSHIP_LOST) {
                return;
            }
            if (operation.phase.compareAndSet(phase, OperationPhase.OWNERSHIP_LOST)) {
                break;
            }
        }
        cancel(operation.timeoutTask.getAndSet(null));
        cancel(operation.retryTask.getAndSet(null));
        cancel(operation.leaseRenewalTask.getAndSet(null));
        submitAbortReliably(operation, QueryStatus.FAILED, false);
        discardPublishedThen(operation, () -> finishWithoutLeaseMutation(operation));
    }

    private void discardPublishedThen(ActiveOperation operation, Runnable continuation) {
        URI published = operation.publishedResult.get();
        if (published == null) {
            continuation.run();
            return;
        }
        if (!submitCopy(() -> attemptDiscardPublished(operation, published, continuation))) {
            scheduleDiscardRetry(operation, continuation);
        }
    }

    private void attemptDiscardPublished(
            ActiveOperation operation, URI published, Runnable continuation) {
        try {
            publisher.discard(operation.job, operation.resultPath);
            operation.publishedResult.compareAndSet(published, null);
            continuation.run();
        } catch (RuntimeException failure) {
            LOG.warn("Pekko published-result cleanup will retry for query {}/{} ({})",
                    operation.job.queryId(), operation.job.attempt(), failure.getClass().getSimpleName());
            scheduleDiscardRetry(operation, continuation);
        }
    }

    private void scheduleDiscardRetry(ActiveOperation operation, Runnable continuation) {
        if (closed.get() || operation.done.get()) {
            abandonForNaturalExpiry(operation);
            return;
        }
        try {
            operation.retryTask.set(terminalRetryScheduler.schedule(
                    () -> discardPublishedThen(operation, continuation),
                    Math.min(timeoutMillis, terminalRetryDelayMillis),
                    TimeUnit.MILLISECONDS));
        } catch (RejectedExecutionException shutdown) {
            abandonForNaturalExpiry(operation);
        }
    }

    private void discardPublished(ActiveOperation operation) {
        URI published = operation.publishedResult.get();
        if (published == null) {
            return;
        }
        try {
            publisher.discard(operation.job, operation.resultPath);
            operation.publishedResult.compareAndSet(published, null);
        } catch (RuntimeException failure) {
            LOG.warn("Pekko local cancellation cleanup deferred for query {}/{} ({})",
                    operation.job.queryId(), operation.job.attempt(), failure.getClass().getSimpleName());
        }
    }

    private static LocalOutcome outcomeFor(Throwable failure) {
        Throwable cause = unwrap(failure);
        return cause instanceof HttpTimeoutException || cause instanceof TimeoutException
                ? LocalOutcome.timedOut()
                : LocalOutcome.failed();
    }

    private static QueryCallback callback(ActiveOperation operation, QueryStatus status, URI result) {
        return status == QueryStatus.FINISHED
                ? new QueryCallback(
                        operation.job.queryId(),
                        operation.job.attempt(),
                        eventId(operation.job, "FINISHED"),
                        status,
                        operation.jobToken,
                        result,
                        "JSON")
                : new QueryCallback(
                        operation.job.queryId(),
                        operation.job.attempt(),
                        eventId(operation.job, status.name()),
                        status,
                        operation.jobToken);
    }

    private void sendDelete(QueryJob job) {
        try {
            sendDeleteAsync(job).join();
        } catch (RuntimeException failure) {
            throw new IllegalStateException("Pekko cancellation request failed");
        }
    }

    private CompletableFuture<Void> sendDeleteAsync(QueryJob job) {
        URI deleteUri = endpoint(
                submitUri,
                QUERY_PATH + "/" + job.queryId() + "/attempts/" + PekkoQueryProtocol.wireAttempt(job));
        HttpRequest request = HttpRequest.newBuilder(deleteUri)
                .timeout(timeout)
                .header("Authorization", authorization)
                .DELETE()
                .build();
        try {
            return client.sendAsync(request, HttpResponse.BodyHandlers.ofInputStream())
                    .orTimeout(timeoutMillis, TimeUnit.MILLISECONDS)
                    .thenAccept(response -> {
                        try (InputStream body = response.body()) {
                            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                                throw new IllegalStateException("Pekko cancellation request failed");
                            }
                        } catch (IOException failure) {
                            throw new CompletionException(failure);
                        }
                    });
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private void sendDeleteBestEffort(ActiveOperation operation) {
        CompletableFuture<Void> existing = operation.deleteFuture.get();
        if (existing != null) {
            return;
        }
        CompletableFuture<Void> requested = sendDeleteAsync(operation.job);
        if (!operation.deleteFuture.compareAndSet(null, requested)) {
            return;
        }
        requested.whenComplete((ignored, failure) -> {
            if (failure != null) {
                LOG.warn("Pekko remote cancellation failed for query {}/{} ({})",
                        operation.job.queryId(), operation.job.attempt(),
                        unwrap(failure).getClass().getSimpleName());
            }
        });
    }

    private void finish(ActiveOperation operation) {
        finish(operation, LeaseDisposition.RELEASE);
    }

    private void finishWithoutLeaseMutation(ActiveOperation operation) {
        finish(operation, LeaseDisposition.NONE);
    }

    private void finish(ActiveOperation operation, LeaseDisposition leaseDisposition) {
        if (!operation.done.compareAndSet(false, true)) {
            return;
        }
        close(operation.body.getAndSet(null));
        cancel(operation.timeoutTask.getAndSet(null));
        cancel(operation.retryTask.getAndSet(null));
        cancel(operation.leaseRenewalTask.getAndSet(null));
        mutateLease(operation, leaseDisposition);
        active.remove(operation.identity, operation);
        operation.completion.complete(null);
    }

    private void abandonForShutdown(ActiveOperation operation) {
        operation.abortCopy();
        finishWithoutLeaseMutation(operation);
    }

    private void abandonForNaturalExpiry(ActiveOperation operation) {
        while (true) {
            OperationPhase phase = operation.phase.get();
            if (phase == OperationPhase.COMPLETED || phase == OperationPhase.OWNERSHIP_LOST) {
                break;
            }
            if (operation.phase.compareAndSet(phase, OperationPhase.OWNERSHIP_LOST)) {
                break;
            }
        }
        cancel(operation.timeoutTask.getAndSet(null));
        cancel(operation.retryTask.getAndSet(null));
        cancel(operation.leaseRenewalTask.getAndSet(null));
        submitControlReliably(() -> {
            operation.abortLocal();
            finishWithoutLeaseMutation(operation);
        });
    }

    private void mutateLease(ActiveOperation operation, LeaseDisposition disposition) {
        if (!operation.ownsLease.get() || disposition == LeaseDisposition.NONE) {
            return;
        }
        try {
            store.releaseExecutionLease(operation.job, processOwner);
        } catch (RuntimeException failure) {
            LOG.warn("Pekko execution lease cleanup failed for query {}/{} ({})",
                    operation.job.queryId(), operation.job.attempt(), failure.getClass().getSimpleName());
        }
    }

    private long retryDelay(int failedAttempt) {
        return Math.min(timeoutMillis, saturatedMultiply(terminalRetryDelayMillis, Math.max(1, failedAttempt)));
    }

    private static long saturatedMultiply(long value, long multiplier) {
        try {
            return Math.multiplyExact(value, multiplier);
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    private static void cancel(Future<?> future) {
        if (future != null) {
            future.cancel(false);
        }
    }

    private static long remainingMillis(long deadlineNanos) {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0) {
            return 1;
        }
        return Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining));
    }

    private static URI validatedBaseUri(URI baseUri) {
        URI required = Objects.requireNonNull(baseUri, "baseUri");
        String scheme = required.getScheme();
        if (!required.isAbsolute()
                || scheme == null
                || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))
                || required.getHost() == null
                || required.getQuery() != null
                || required.getFragment() != null
                || required.getUserInfo() != null) {
            throw new IllegalArgumentException("baseUri must be an absolute HTTP(S) URI");
        }
        return required;
    }

    private static String validatedToken(String serviceToken) {
        if (serviceToken == null || serviceToken.isBlank()) {
            throw new IllegalArgumentException("serviceToken must not be blank");
        }
        for (int index = 0; index < serviceToken.length(); index++) {
            char character = serviceToken.charAt(index);
            if (character < 0x21 || character > 0x7e) {
                throw new IllegalArgumentException("serviceToken must contain visible ASCII only");
            }
        }
        return serviceToken;
    }

    private static String validatedOwner(String owner) {
        if (owner == null || owner.isBlank() || owner.length() > 128) {
            throw new IllegalArgumentException("processOwner must contain between 1 and 128 characters");
        }
        return owner;
    }

    private static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isNegative() || value.isZero()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    private static long toPositiveMillis(Duration value, String name) {
        try {
            long millis = value.toMillis();
            if (millis <= 0) {
                throw new IllegalArgumentException(name + " must be representable in positive milliseconds");
            }
            return millis;
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException(name + " must be representable in positive milliseconds", overflow);
        }
    }

    private static URI endpoint(URI baseUri, String path) {
        try {
            return new URI(
                    baseUri.getScheme().toLowerCase(java.util.Locale.ROOT),
                    null,
                    baseUri.getHost(),
                    baseUri.getPort(),
                    path,
                    null,
                    null);
        } catch (URISyntaxException impossible) {
            throw new IllegalArgumentException("baseUri must be an absolute HTTP(S) URI");
        }
    }

    private static UUID eventId(QueryJob job, String event) {
        return UUID.nameUUIDFromBytes(
                (job.queryId() + ":" + job.attempt() + ":PEKKO_" + event)
                        .getBytes(StandardCharsets.UTF_8));
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException || current instanceof java.util.concurrent.ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static void close(InputStream input) {
        if (input == null) {
            return;
        }
        try {
            input.close();
        } catch (IOException ignored) {
            // Publisher identity checks own partial-file containment.
        }
    }

    private enum OperationPhase {
        ACTIVE,
        TIMED_OUT,
        CANCELLED,
        FINISHED_DELIVERY,
        TERMINAL_DELIVERY,
        OWNERSHIP_LOST,
        COMPLETED
    }

    private enum LeaseDisposition {
        NONE,
        RELEASE
    }

    private record LocalOutcome(QueryStatus status, URI result) {
        private static LocalOutcome finished(URI result) {
            return new LocalOutcome(QueryStatus.FINISHED, result);
        }

        private static LocalOutcome failed() {
            return new LocalOutcome(QueryStatus.FAILED, null);
        }

        private static LocalOutcome timedOut() {
            return new LocalOutcome(QueryStatus.TIMEOUT, null);
        }
    }

    private record QueryIdentity(UUID queryId, int attempt) {
        private static QueryIdentity from(QueryJob job) {
            return new QueryIdentity(job.queryId(), job.attempt());
        }
    }

    private static final class ActiveOperation {

        private final QueryIdentity identity;
        private final QueryJob job;
        private final String resultPath;
        private final String jobToken;
        private final AtomicReference<OperationPhase> phase = new AtomicReference<>(OperationPhase.ACTIVE);
        private final AtomicBoolean done = new AtomicBoolean();
        private final AtomicBoolean terminalWorkflowStarted = new AtomicBoolean();
        private final AtomicBoolean accepted = new AtomicBoolean();
        private final AtomicBoolean runningInFlight = new AtomicBoolean();
        private final AtomicBoolean copyScheduled = new AtomicBoolean();
        private final AtomicBoolean copyStarted = new AtomicBoolean();
        private final AtomicBoolean ownsLease = new AtomicBoolean();
        private final AtomicReference<InputStream> body = new AtomicReference<>();
        private final AtomicReference<CompletableFuture<HttpResponse<InputStream>>> response = new AtomicReference<>();
        private final AtomicReference<Future<?>> copyTask = new AtomicReference<>();
        private final AtomicReference<ScheduledFuture<?>> timeoutTask = new AtomicReference<>();
        private final AtomicReference<ScheduledFuture<?>> retryTask = new AtomicReference<>();
        private final AtomicReference<ScheduledFuture<?>> leaseRenewalTask = new AtomicReference<>();
        private final AtomicReference<URI> publishedResult = new AtomicReference<>();
        private final AtomicReference<CompletableFuture<Void>> deleteFuture = new AtomicReference<>();
        private final CompletableFuture<LocalOutcome> localWork = new CompletableFuture<>();
        private final CompletableFuture<Void> completion = new CompletableFuture<>();

        private ActiveOperation(QueryIdentity identity, QueryJob job, String resultPath, String jobToken) {
            this.identity = identity;
            this.job = job;
            this.resultPath = resultPath;
            this.jobToken = jobToken;
        }

        private void response(CompletableFuture<HttpResponse<InputStream>> responseFuture) {
            response.set(responseFuture);
            if (phase.get() != OperationPhase.ACTIVE) {
                responseFuture.cancel(true);
            }
        }

        private void installTimeout(ScheduledFuture<?> future) {
            timeoutTask.set(future);
            if (phase.get() != OperationPhase.ACTIVE) {
                cancel(timeoutTask.getAndSet(null));
            }
        }

        private void installLeaseRenewal(ScheduledFuture<?> future) {
            leaseRenewalTask.set(future);
            if (done.get() || phase.get() == OperationPhase.CANCELLED
                    || phase.get() == OperationPhase.COMPLETED
                    || phase.get() == OperationPhase.OWNERSHIP_LOST) {
                cancel(leaseRenewalTask.getAndSet(null));
            }
        }

        private void abortLocal() {
            CompletableFuture<HttpResponse<InputStream>> pendingResponse = response.get();
            if (pendingResponse != null) {
                pendingResponse.cancel(true);
            }
            close(body.getAndSet(null));
            abortCopy();
        }

        private void abortCopy() {
            Future<?> task = copyTask.get();
            if (task != null && task.cancel(true) && !copyStarted.get()) {
                localWork.complete(LocalOutcome.failed());
            }
        }

        private void completeIdleWork(QueryStatus status) {
            if (!accepted.get() || copyScheduled.get() || runningInFlight.get()) {
                return;
            }
            localWork.complete(status == QueryStatus.TIMEOUT
                    ? LocalOutcome.timedOut() : LocalOutcome.failed());
        }

        private void awaitLocalWork(long timeoutMillis) {
            try {
                localWork.get(timeoutMillis, TimeUnit.MILLISECONDS);
            } catch (Exception ignored) {
                // Local close/interrupt was already requested; shutdown remains bounded.
            }
        }

        private void awaitCompletion(long timeoutMillis) {
            try {
                completion.get(timeoutMillis, TimeUnit.MILLISECONDS);
            } catch (Exception ignored) {
                // Completion gate is bounded during cancel and Spring shutdown.
            }
        }

        private void awaitDelete(long timeoutMillis) {
            CompletableFuture<Void> delete = deleteFuture.get();
            if (delete == null) {
                return;
            }
            try {
                delete.get(timeoutMillis, TimeUnit.MILLISECONDS);
            } catch (Exception ignored) {
                // The HTTP future has its own timeout; shutdown remains bounded.
            }
        }
    }

    private static final class OwnershipLostException extends RuntimeException {
    }
}
