package com.company.paimon.gateway;

import com.company.paimon.gateway.audit.QueryAuditService;
import com.company.paimon.gateway.flink.Fabric8FlinkJobGateway;
import com.company.paimon.gateway.flink.FlinkJobGateway;
import com.company.paimon.gateway.flink.FlinkStatusReconciler;
import com.company.paimon.gateway.flink.FlinkStatusRecovery;
import com.company.paimon.gateway.job.JdbcQueryJobStore;
import com.company.paimon.gateway.job.QueryDispatchRecovery;
import com.company.paimon.gateway.job.QueryJobStore;
import com.company.paimon.gateway.job.JobTokenService;
import com.company.paimon.gateway.job.QuerySubmissionService;
import com.company.paimon.gateway.job.QueryCleanupService;
import com.company.paimon.gateway.job.QueryLifecycleService;
import com.company.paimon.gateway.job.QueryJobStateMachine;
import com.company.paimon.gateway.job.QueryJobTransitionService;
import com.company.paimon.gateway.job.RuntimeDescriptorSettings;
import com.company.paimon.gateway.result.ResultPathFactory;
import com.company.paimon.gateway.result.JdbcQueryResultRepository;
import com.company.paimon.gateway.result.QueryResultRepository;
import com.company.paimon.gateway.result.ResultAccessService;
import com.company.paimon.gateway.sql.SqlAnalyzer;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.PlatformTransactionManager;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;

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
    QuerySubmissionService querySubmissionService(
            QueryJobStore store,
            FlinkJobGateway flink,
            ResultPathFactory resultPaths,
            JobTokenService jobTokens,
            Clock clock,
            RuntimeDescriptorSettings descriptorSettings,
            ResultAccessService resultAccess,
            QueryAuditService audit,
            PlatformTransactionManager transactionManager) {
        return new QuerySubmissionService(
                store, flink, resultPaths, jobTokens, clock, descriptorSettings, resultAccess, audit,
                transactionManager);
    }

    @Bean
    QueryDispatchRecovery queryDispatchRecovery(
            QuerySubmissionService submissions,
            @Value("${query-dispatch.recovery-batch-size:100}") int batchSize) {
        return new QueryDispatchRecovery(submissions, batchSize);
    }

    @Bean
    QueryCleanupService queryCleanupService(
            ResultPathFactory resultPaths, ResultAccessService resultAccess, FlinkJobGateway flink) {
        return new QueryCleanupService(resultPaths, resultAccess, flink);
    }

    @Bean
    QueryLifecycleService queryLifecycleService(
            QuerySubmissionService submissions,
            QueryCleanupService cleanup,
            ResultAccessService resultAccess,
            QueryAuditService audit) {
        return new QueryLifecycleService(submissions, cleanup, resultAccess, audit);
    }
}
