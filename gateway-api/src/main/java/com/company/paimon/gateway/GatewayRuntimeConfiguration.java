package com.company.paimon.gateway;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.execution.ExecutionBackend;
import com.company.paimon.gateway.execution.QueryExecutionEventService;
import com.company.paimon.gateway.execution.QueryExecutionRouter;
import com.company.paimon.gateway.flink.Fabric8FlinkJobGateway;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.flink.FlinkStatusReconciler;
import com.company.paimon.gateway.flink.FlinkStatusRecovery;
import com.company.paimon.gateway.job.JdbcQueryJobStore;
import com.company.paimon.gateway.job.QueryDispatchRecovery;
import com.company.paimon.gateway.job.QueryDispatchMetrics;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.JobTokenService;
import com.company.paimon.gateway.job.QuerySubmissionService;
import com.company.paimon.gateway.job.QueryCleanupService;
import com.company.paimon.gateway.job.QueryLifecycleService;
import com.company.paimon.gateway.job.QueryJobStateMachine;
import com.company.paimon.gateway.job.QueryJobTransitionService;
import com.company.paimon.gateway.job.RuntimeDescriptorSettings;
import com.company.paimon.gateway.pekko.PekkoQueryExecutionBackend;
import com.company.paimon.gateway.pekko.PekkoExecutionLeaseGuard;
import com.company.paimon.gateway.pekko.PekkoQueryProtocol;
import com.company.paimon.gateway.pekko.PekkoResultPublisher;
import com.company.paimon.gateway.pekko.PekkoStatusRecovery;
import com.company.paimon.gateway.pekko.PekkoTableInspectorClient;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.company.paimon.gateway.result.JdbcQueryResultRepository;
import com.company.paimon.gateway.result.QueryResultRepository;
import com.company.paimon.gateway.result.ResultAccessService;
import com.company.paimon.gateway.sql.SqlAnalyzer;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.net.URI;
import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Configuration
@EnableScheduling
public class GatewayRuntimeConfiguration {

    @Bean
    @ConditionalOnMissingBean
    KubernetesClient kubernetesClient() {
        return new KubernetesClientBuilder().build();
    }

    @Bean
    ResultPathFactory resultPathFactory(@Value("${result-storage.base-uri:file:///results/}") URI baseUri) {
        return new ResultPathFactory(baseUri);
    }

    @Bean
    FlinkJobGateway flinkJobGateway(
            KubernetesClient client,
            @Value("${flink.namespace:paimon-gateway}") String namespace,
            @Value("${gateway.base-url:http://localhost:8080}") URI gatewayBaseUri,
            ResultPathFactory resultPaths,
            @Value("${result-storage.claim-name:paimon-query-results}") String resultClaimName,
            @Value("${flink.runner-image:paimon-query-runner:1.0.0}") String runnerImage,
            @Value("${flink.runner-jar-uri:local:///opt/flink/usrlib/paimon-query-runner.jar}") URI runnerJarUri,
            @Value("${flink.session-deployment-name:paimon-query-session}") String sessionDeploymentName,
            @Value("${flink.service-account:flink}") String serviceAccount) {
        return new Fabric8FlinkJobGateway(
                client, namespace, gatewayBaseUri, resultPaths.baseUri(), resultClaimName,
                runnerImage, runnerJarUri, sessionDeploymentName, serviceAccount);
    }

    @Bean
    QueryExecutionRouter queryExecutionRouter(
            FlinkJobGateway flink,
            ObjectProvider<PekkoQueryExecutionBackend> pekko,
            @Value("${gateway.execution.preview-backend:flink}") String previewBackend,
            @Value("${pekko.enabled:false}") boolean pekkoEnabled) {
        ExecutionBackend backend;
        try {
            backend = ExecutionBackend.valueOf(previewBackend.trim().toUpperCase(Locale.ROOT));
        } catch (RuntimeException invalidBackend) {
            throw new IllegalArgumentException("gateway.execution.preview-backend must name an execution backend", invalidBackend);
        }
        PekkoQueryExecutionBackend configuredPekko = pekko.getIfAvailable();
        if (backend == ExecutionBackend.PEKKO && !pekkoEnabled) {
            throw new IllegalArgumentException("PEKKO preview requires pekko.enabled=true");
        }
        if (configuredPekko == null) {
            return new QueryExecutionRouter(backend, Map.of(ExecutionBackend.FLINK, flink));
        }
        return new QueryExecutionRouter(backend, Map.of(
                ExecutionBackend.FLINK, flink, ExecutionBackend.PEKKO, configuredPekko));
    }

    @Bean
    PekkoExecutionLeaseGuard pekkoExecutionLeaseGuard(
            QueryJobStore store, @Value("${pekko.enabled:false}") boolean pekkoEnabled) {
        return new PekkoExecutionLeaseGuard(store, pekkoEnabled);
    }

    @Bean(name = "queryDispatchExecutor", destroyMethod = "destroy")
    ExecutorService queryDispatchExecutor(ObjectProvider<MeterRegistry> meterRegistries) {
        AtomicInteger sequence = new AtomicInteger();
        ManagedGatewayExecutor executor = new ManagedGatewayExecutor(
                4,
                4,
                0,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(256),
                runnable -> {
                    Thread thread = new Thread(runnable, "query-dispatch-" + sequence.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                },
                new ThreadPoolExecutor.AbortPolicy());
        MeterRegistry meterRegistry = meterRegistries.getIfAvailable();
        if (meterRegistry != null) {
            Gauge.builder("paimon.gateway.query.dispatch.executor.active", executor, ThreadPoolExecutor::getActiveCount)
                    .description("Active initial query dispatch workers")
                    .register(meterRegistry);
            Gauge.builder("paimon.gateway.query.dispatch.executor.queue.size", executor,
                            value -> value.getQueue().size())
                    .description("Queued initial query dispatch tasks")
                    .register(meterRegistry);
            Gauge.builder("paimon.gateway.query.dispatch.executor.queue.remaining", executor,
                            value -> value.getQueue().remainingCapacity())
                    .description("Remaining initial query dispatch queue capacity")
                    .register(meterRegistry);
        }
        return executor;
    }

    @Bean(name = "pekkoResultExecutor", destroyMethod = "destroy")
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    ExecutorService pekkoResultExecutor() {
        AtomicInteger sequence = new AtomicInteger();
        return new ManagedGatewayExecutor(
                8,
                8,
                0,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(64),
                runnable -> {
                    Thread thread = new Thread(runnable, "pekko-gateway-copy-" + sequence.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                },
                new ThreadPoolExecutor.AbortPolicy());
    }

    @Bean(name = "pekkoAbortExecutor", destroyMethod = "destroy")
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    ExecutorService pekkoAbortExecutor() {
        AtomicInteger sequence = new AtomicInteger();
        return new ManagedGatewayExecutor(
                8, 8, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(64),
                runnable -> {
                    Thread thread = new Thread(runnable, "pekko-gateway-abort-"
                            + sequence.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                },
                new ThreadPoolExecutor.AbortPolicy());
    }

    @Bean(name = "pekkoEventExecutor", destroyMethod = "destroy")
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    ExecutorService pekkoEventExecutor() {
        AtomicInteger sequence = new AtomicInteger();
        return new ManagedGatewayExecutor(
                4, 4, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(32),
                runnable -> {
                    Thread thread = new Thread(runnable, "pekko-gateway-event-"
                            + sequence.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                },
                new ThreadPoolExecutor.AbortPolicy());
    }

    @Bean(name = "pekkoOperationTimerScheduler", destroyMethod = "destroy")
    @Primary
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    ScheduledExecutorService pekkoOperationTimerScheduler() {
        AtomicInteger sequence = new AtomicInteger();
        ManagedPekkoScheduler scheduler = new ManagedPekkoScheduler(runnable -> {
            Thread thread = new Thread(runnable, "pekko-gateway-operation-timer-" + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
        scheduler.setRemoveOnCancelPolicy(true);
        return scheduler;
    }

    @Bean(name = "pekkoTerminalRetryScheduler", destroyMethod = "destroy")
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    ScheduledExecutorService pekkoTerminalRetryScheduler() {
        AtomicInteger sequence = new AtomicInteger();
        ManagedPekkoScheduler scheduler = new ManagedPekkoScheduler(runnable -> {
            Thread thread = new Thread(runnable, "pekko-gateway-terminal-retry-" + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
        scheduler.setRemoveOnCancelPolicy(true);
        return scheduler;
    }

    @Bean(name = "pekkoLeaseScheduler", destroyMethod = "destroy")
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    ScheduledExecutorService pekkoLeaseScheduler() {
        AtomicInteger sequence = new AtomicInteger();
        ManagedPekkoScheduler scheduler = new ManagedPekkoScheduler(runnable -> {
            Thread thread = new Thread(runnable, "pekko-gateway-lease-" + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
        scheduler.setRemoveOnCancelPolicy(true);
        return scheduler;
    }

    @Bean(name = "pekkoRecoveryTriggerScheduler", destroyMethod = "destroy")
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    ScheduledExecutorService pekkoRecoveryTriggerScheduler() {
        AtomicInteger sequence = new AtomicInteger();
        ManagedPekkoScheduler scheduler = new ManagedPekkoScheduler(runnable -> {
            Thread thread = new Thread(runnable, "pekko-gateway-recovery-trigger-" + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
        scheduler.setRemoveOnCancelPolicy(true);
        return scheduler;
    }

    @Bean(name = "pekkoRecoveryExecutor", destroyMethod = "destroy")
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    ExecutorService pekkoRecoveryExecutor() {
        AtomicInteger sequence = new AtomicInteger();
        return new ManagedGatewayExecutor(
                4, 4, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(32),
                runnable -> {
                    Thread thread = new Thread(runnable, "pekko-gateway-recovery-worker-"
                            + sequence.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                },
                new ThreadPoolExecutor.AbortPolicy());
    }

    @Bean(name = "pekkoProcessGeneration")
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    String pekkoProcessGeneration() {
        return UUID.randomUUID().toString();
    }

    @Bean
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    PekkoResultPublisher pekkoResultPublisher(
            ResultPathFactory resultPaths,
            com.company.paimon.gateway.result.PreviewResultCache previewCache,
            @Value("${pekko-query.max-result-bytes:2097152}") long maxResultBytes) {
        return new PekkoResultPublisher(resultPaths, maxResultBytes, previewCache);
    }

    @Bean
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    PekkoTableInspectorClient pekkoTableInspectorClient(
            @Value("${pekko-query.base-url:http://localhost:8091}") URI baseUri,
            @Value("${pekko-query.service-token:}") String serviceToken,
            @Value("${pekko-query.timeout:30s}") Duration timeout) {
        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(timeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        return new PekkoTableInspectorClient(client, baseUri, serviceToken, timeout);
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    PekkoQueryExecutionBackend pekkoQueryExecutionBackend(
            @Value("${pekko-query.base-url:http://localhost:8091}") URI baseUri,
            @Value("${pekko-query.service-token:}") String serviceToken,
            @Value("${pekko-query.timeout:30s}") Duration timeout,
            @Value("${runtime-descriptor.max-rows:1000}") int previewDefaultMaxRows,
            @Value("${pekko-query.max-result-bytes:2097152}") long maxResultBytes,
            PekkoResultPublisher publisher,
            QueryExecutionEventService events,
            QueryJobStore store,
            @Qualifier("pekkoProcessGeneration") String processOwner,
            @Value("${pekko-query.execution-lease-duration:90s}") Duration leaseDuration,
            @Value("${pekko-query.execution-lease-renew-interval:20s}") Duration renewInterval,
            @Qualifier("pekkoResultExecutor") ExecutorService copyExecutor,
            @Qualifier("pekkoAbortExecutor") ExecutorService abortExecutor,
            @Qualifier("pekkoEventExecutor") ExecutorService eventExecutor,
            @Qualifier("pekkoOperationTimerScheduler") ScheduledExecutorService operationTimerScheduler,
            @Qualifier("pekkoTerminalRetryScheduler") ScheduledExecutorService terminalRetryScheduler,
            @Qualifier("pekkoLeaseScheduler") ScheduledExecutorService leaseScheduler,
            @Value("${pekko-query.terminal-event-attempts:5}") int terminalEventAttempts,
            @Value("${pekko-query.terminal-event-retry-delay:100ms}") Duration terminalEventRetryDelay) {
        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(timeout)
                .executor(abortExecutor)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        return new PekkoQueryExecutionBackend(
                client,
                baseUri,
                serviceToken,
                timeout,
                new PekkoQueryProtocol(previewDefaultMaxRows, timeout, maxResultBytes),
                publisher,
                events,
                store,
                processOwner,
                leaseDuration,
                renewInterval,
                copyExecutor,
                abortExecutor,
                eventExecutor,
                operationTimerScheduler,
                terminalRetryScheduler,
                leaseScheduler,
                terminalEventAttempts,
                terminalEventRetryDelay);
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnProperty(name = "pekko.enabled", havingValue = "true")
    PekkoStatusRecovery pekkoStatusRecovery(
            QueryJobStore store,
            QueryExecutionEventService events,
            JobTokenService jobTokens,
            @Value("${pekko-query.recovery-batch-size:100}") int batchSize,
            @Value("${pekko-query.recovery-interval-ms:30000}") long intervalMs,
            @Value("${pekko-query.execution-lease-duration:90s}") Duration leaseDuration,
            @Value("${pekko-query.execution-lease-renew-interval:20s}") Duration renewInterval,
            @Value("${pekko-query.terminal-event-retry-delay:100ms}") Duration retryDelay,
            @Qualifier("pekkoRecoveryTriggerScheduler") ScheduledExecutorService triggerScheduler,
            @Qualifier("pekkoRecoveryExecutor") ExecutorService recoveryExecutor,
            @Qualifier("pekkoLeaseScheduler") ScheduledExecutorService leaseScheduler,
            @Qualifier("pekkoProcessGeneration") String processOwner) {
        return new PekkoStatusRecovery(
                store,
                events,
                jobTokens,
                batchSize,
                36,
                intervalMs,
                leaseDuration,
                renewInterval,
                retryDelay,
                triggerScheduler,
                recoveryExecutor,
                leaseScheduler,
                processOwner);
    }

    @Bean
    QueryJobStore queryJobStore(JdbcTemplate jdbc, PlatformTransactionManager transactionManager) {
        return new JdbcQueryJobStore(jdbc, transactionManager);
    }

    @Bean
    FlinkStatusReconciler flinkStatusReconciler(QueryJobStore store, Clock clock) {
        return new FlinkStatusReconciler(new QueryJobTransitionService(store, new QueryJobStateMachine(), clock));
    }

    @Bean
    @ConditionalOnProperty(name = "flink.recovery-enabled", havingValue = "true", matchIfMissing = true)
    FlinkStatusRecovery flinkStatusRecovery(
            QueryJobStore store,
            FlinkJobGateway flink,
            FlinkStatusReconciler reconciler,
            @Value("${flink.recovery-batch-size:100}") int batchSize,
            @Value("${flink.recovery-interval-ms:30000}") long intervalMs,
            Clock clock) {
        return new FlinkStatusRecovery(store, flink, reconciler, batchSize, intervalMs, clock);
    }

    @Bean
    Clock gatewayClock() {
        return Clock.systemUTC();
    }

    @Bean
    JobTokenService jobTokenService(
            @Value("${gateway.job-token-secret:local-development-job-token-secret}") String secret,
            @Value("${gateway.job-token-lifetime:24h}") Duration lifetime,
            Clock clock) {
        return new JobTokenService(secret, clock, lifetime);
    }

    @Bean
    SqlAnalyzer sqlAnalyzer() {
        return new SqlAnalyzer();
    }

    @Bean
    QueryResultRepository queryResultRepository(JdbcTemplate jdbcTemplate) {
        return new JdbcQueryResultRepository(jdbcTemplate);
    }

    @Bean
    ResultAccessService resultAccessService(
            ResultPathFactory resultPaths,
            QueryResultRepository results,
            Clock clock,
            @Value("${result-access.lifetime:5m}") Duration lifetime,
            @Value("${result-access.signing-secret:local-development-result-signing-secret}") String signingSecret,
            @Value("${result-access.download-base-uri:http://localhost:8080/api/query-results/download}") URI downloadBaseUri) {
        return new ResultAccessService(resultPaths, results, clock, lifetime, signingSecret, downloadBaseUri);
    }

    @Bean
    QueryExecutionEventService queryExecutionEventService(
            QueryJobStore store,
            JobTokenService jobTokens,
            ResultAccessService resultAccess,
            QueryAuditService audit,
            PlatformTransactionManager transactionManager,
            Clock clock) {
        return new QueryExecutionEventService(
                store,
                new QueryJobTransitionService(store, new QueryJobStateMachine(), clock),
                jobTokens,
                resultAccess,
                audit,
                new TransactionTemplate(transactionManager));
    }

    @Bean
    QuerySubmissionService querySubmissionService(
            QueryJobStore store,
            QueryExecutionRouter executionRouter,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock,
            RuntimeDescriptorSettings descriptorSettings,
            ResultAccessService resultAccess,
            QueryAuditService audit,
            QueryExecutionEventService executionEvents,
            QueryDispatchMetrics dispatchMetrics,
            @Qualifier("queryDispatchExecutor") ExecutorService dispatchExecutor) {
        return new QuerySubmissionService(
                store, executionRouter, resultPaths, jobTokens, clock, descriptorSettings, resultAccess, audit,
                executionEvents, dispatchExecutor, dispatchMetrics);
    }

    @Bean
    QueryDispatchMetrics queryDispatchMetrics(ObjectProvider<MeterRegistry> meterRegistries) {
        MeterRegistry meterRegistry = meterRegistries.getIfAvailable();
        return meterRegistry == null ? QueryDispatchMetrics.noop() : new QueryDispatchMetrics(meterRegistry);
    }

    @Bean
    QueryDispatchRecovery queryDispatchRecovery(
            QuerySubmissionService submissions,
            @Value("${query-dispatch.recovery-batch-size:100}") int batchSize) {
        return new QueryDispatchRecovery(submissions, batchSize);
    }

    @Bean
    QueryCleanupService queryCleanupService(
            ResultPathFactory resultPaths, ResultAccessService resultAccess, QueryExecutionRouter executionRouter) {
        return new QueryCleanupService(resultPaths, resultAccess, executionRouter);
    }

    @Bean
    QueryLifecycleService queryLifecycleService(
            QuerySubmissionService submissions,
            QueryCleanupService cleanup,
            ResultAccessService resultAccess,
            QueryAuditService audit) {
        return new QueryLifecycleService(submissions, cleanup, resultAccess, audit);
    }

    static final class ManagedGatewayExecutor extends ThreadPoolExecutor {

        private ManagedGatewayExecutor(
                int corePoolSize,
                int maximumPoolSize,
                long keepAliveTime,
                TimeUnit unit,
                ArrayBlockingQueue<Runnable> workQueue,
                java.util.concurrent.ThreadFactory threadFactory,
                RejectedExecutionHandler handler) {
            super(corePoolSize, maximumPoolSize, keepAliveTime, unit, workQueue, threadFactory, handler);
        }

        public void destroy() {
            shutdownNowAndAwait(this);
        }
    }

    static final class ManagedPekkoScheduler extends ScheduledThreadPoolExecutor {

        private ManagedPekkoScheduler(java.util.concurrent.ThreadFactory threadFactory) {
            super(1, threadFactory, new ThreadPoolExecutor.AbortPolicy());
        }

        public void destroy() {
            shutdownNowAndAwait(this);
        }
    }

    private static void shutdownNowAndAwait(ExecutorService executor) {
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException interrupted) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
