# Task 09：实现 Flink K8s 编排服务（gateway-flink）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 09 |
| 阶段 | 核心后端（第 1 层） |
| 依赖 | Task 01（后端工程结构）、Task 05（Flink Operator 部署） |
| 对应设计章节 | 第 6.3 节、第 12 节（K8s 资源设计）、第 8 节（查询路由） |
| 预估耗时 | 8-10 小时 |

## 目标

实现 FlinkSessionJob / FlinkDeployment CR 的创建、查询、删除、状态监听，以及查询路由判断逻辑。

## 执行步骤

### 1. 创建 Fabric8 Kubernetes Client 配置

`gateway-flink/src/main/java/.../flink/config/FlinkConfig.java`

```java
@Configuration
@ConfigurationProperties(prefix = "flink")
@Data
public class FlinkConfig {
    private String namespace = "paimon-gateway";
    private String sessionCluster = "paimon-query-session";
    private String queryImage = "your-registry/flink-paimon-query:1.0.0";
    private String queryRunnerJar = "local:///opt/flink/usrlib/paimon-query-runner.jar";
    private String gravitinoUrl = "http://gravitino-server:8090";
    private String metalake = "prod_lake";
    private String catalog = "paimon_catalog";
    private String gatewayCallbackUrl = "http://paimon-gateway-api:8080/internal/query/callback";

    // Preview 资源配置
    private int previewParallelism = 2;
    private int previewMaxRows = 1000;

    // Export 资源配置
    private int exportParallelism = 8;
    private int exportJmMemory = 4096;
    private int exportTmMemory = 8192;
    private int exportTmReplicas = 4;
}
```

`application.yml` 中添加：

```yaml
flink:
  namespace: paimon-gateway
  session-cluster: paimon-query-session
  query-image: your-registry/flink-paimon-query:1.0.0
  query-runner-jar: local:///opt/flink/usrlib/paimon-query-runner.jar
  gravitino-url: http://gravitino-server.paimon-gateway.svc:8090
  metalake: prod_lake
  catalog: paimon_catalog
  gateway-callback-url: http://paimon-gateway-api:8080/internal/query/callback
```

### 2. 创建 Fabric8 Client Bean

```java
@Configuration
public class KubernetesClientConfig {
    @Bean
    public KubernetesClient kubernetesClient() {
        return new KubernetesClientBuilder().build();
        // 自动读取 in-cluster config 或 ~/.kube/config
    }
}
```

### 3. 创建 FlinkSessionJobBuilder

`gateway-flink/src/main/java/.../flink/FlinkSessionJobBuilder.java`

```java
@Component
public class FlinkSessionJobBuilder {
    @Autowired private FlinkConfig config;

    /**
     * 构建 Preview 查询的 FlinkSessionJob YAML（第 12.3 节）
     */
    public FlinkSessionJob buildPreviewJob(String queryId, String sqlFilePath,
                                             String resultPath) {
        FlinkSessionJob job = new FlinkSessionJob();
        job.setApiVersion("flink.apache.org/v1beta1");
        job.setKind("FlinkSessionJob");

        ObjectMeta metadata = new ObjectMeta();
        metadata.setName("preview-query-" + queryId);
        metadata.setNamespace(config.getNamespace());
        metadata.setLabels(Map.of(
            "app", "paimon-query",
            "query-type", "preview",
            "query-id", queryId
        ));
        job.setMetadata(metadata);

        // 构建 spec
        Map<String, Object> spec = new LinkedHashMap<>();
        spec.put("deploymentName", config.getSessionCluster());

        Map<String, Object> jobSpec = new LinkedHashMap<>();
        jobSpec.put("jarURI", config.getQueryRunnerJar());
        jobSpec.put("entryClass", "com.company.paimon.gateway.runner.QueryRunner");
        jobSpec.put("args", List.of(
            "--query-id=" + queryId,
            "--query-type=preview",
            "--sql-file=" + sqlFilePath,
            "--result-path=" + resultPath,
            "--result-format=json",
            "--max-rows=" + config.getPreviewMaxRows(),
            "--gravitino-url=" + config.getGravitinoUrl(),
            "--metalake=" + config.getMetalake(),
            "--catalog=" + config.getCatalog(),
            "--gateway-callback-url=" + config.getGatewayCallbackUrl()
        ));
        jobSpec.put("parallelism", config.getPreviewParallelism());
        jobSpec.put("upgradeMode", "stateless");

        spec.put("job", jobSpec);
        // 使用 additionalProperties 或 raw map 设置
        job.setSpec(spec);

        return job;
    }
}
```

### 4. 创建 FlinkDeploymentBuilder

`gateway-flink/src/main/java/.../flink/FlinkDeploymentBuilder.java`

```java
@Component
public class FlinkDeploymentBuilder {
    @Autowired private FlinkConfig config;

    /**
     * 构建 Export 查询的独立 FlinkDeployment（第 12.4 节）
     * 每个 Export 任务创建独立的 Flink 集群
     */
    public FlinkDeployment buildExportJob(String queryId, String sqlFilePath,
                                            String resultPath) {
        FlinkDeployment deployment = new FlinkDeployment();
        deployment.setApiVersion("flink.apache.org/v1beta1");
        deployment.setKind("FlinkDeployment");

        ObjectMeta metadata = new ObjectMeta();
        metadata.setName("export-query-" + queryId);
        metadata.setNamespace(config.getNamespace());
        metadata.setLabels(Map.of(
            "app", "paimon-query",
            "query-type", "export",
            "query-id", queryId
        ));
        deployment.setMetadata(metadata);

        // spec 包含：
        //   image, flinkVersion, mode, serviceAccount
        //   flinkConfiguration (batch mode, parallelism)
        //   jobManager (memory, cpu)
        //   taskManager (replicas, memory, cpu)
        //   job (jarURI, entryClass, args, parallelism)

        return deployment;
    }
}
```

### 5. 创建 FlinkK8sClientService（核心）

`gateway-flink/src/main/java/.../flink/FlinkK8sClientService.java`

```java
@Service
@Slf4j
public class FlinkK8sClientService {
    @Autowired private KubernetesClient k8sClient;
    @Autowired private FlinkConfig config;
    @Autowired private FlinkSessionJobBuilder sessionJobBuilder;
    @Autowired private FlinkDeploymentBuilder deploymentBuilder;

    /**
     * 创建 FlinkSessionJob（Preview 查询）
     */
    public String createPreviewJob(String queryId, String sqlFilePath, String resultPath) {
        FlinkSessionJob job = sessionJobBuilder.buildPreviewJob(queryId, sqlFilePath, resultPath);
        k8sClient.resource(job).inNamespace(config.getNamespace()).create();
        log.info("Created FlinkSessionJob: preview-query-{}", queryId);
        return "preview-query-" + queryId;
    }

    /**
     * 创建 FlinkDeployment（Export 查询）
     */
    public String createExportJob(String queryId, String sqlFilePath, String resultPath) {
        FlinkDeployment deployment = deploymentBuilder.buildExportJob(queryId, sqlFilePath, resultPath);
        k8sClient.resource(deployment).inNamespace(config.getNamespace()).create();
        log.info("Created FlinkDeployment: export-query-{}", queryId);
        return "export-query-" + queryId;
    }

    /**
     * 查询 FlinkSessionJob 状态
     */
    public FlinkJobStatus getSessionJobStatus(String jobName) {
        FlinkSessionJob job = k8sClient.resources(FlinkSessionJob.class)
            .inNamespace(config.getNamespace())
            .withName(jobName)
            .get();
        return parseStatus(job);
    }

    /**
     * 查询 FlinkDeployment 状态
     */
    public FlinkJobStatus getDeploymentStatus(String deploymentName) {
        FlinkDeployment deployment = k8sClient.resources(FlinkDeployment.class)
            .inNamespace(config.getNamespace())
            .withName(deploymentName)
            .get();
        return parseDeploymentStatus(deployment);
    }

    /**
     * 删除 FlinkSessionJob
     */
    public void deleteSessionJob(String jobName) {
        k8sClient.resources(FlinkSessionJob.class)
            .inNamespace(config.getNamespace())
            .withName(jobName)
            .delete();
        log.info("Deleted FlinkSessionJob: {}", jobName);
    }

    /**
     * 删除 FlinkDeployment
     */
    public void deleteDeployment(String deploymentName) {
        k8sClient.resources(FlinkDeployment.class)
            .inNamespace(config.getNamespace())
            .withName(deploymentName)
            .delete();
        log.info("Deleted FlinkDeployment: {}", deploymentName);
    }

    /**
     * 解析 CR 状态为统一的 FlinkJobStatus
     */
    private FlinkJobStatus parseStatus(FlinkSessionJob job) {
        // 从 job.getStatus() 中提取：
        //   jobStatus.state (RUNNING, FINISHED, FAILED, CANCELLED)
        //   jobStatus.jobId
        //   jobStatus.startTime
        //   error 信息
    }
}
```

### 6. 创建 FlinkStatusWatcher

`gateway-flink/src/main/java/.../flink/FlinkStatusWatcher.java`

```java
@Component
@Slf4j
public class FlinkStatusWatcher {
    @Autowired private KubernetesClient k8sClient;
    @Autowired private FlinkConfig config;
    @Autowired private QueryJobService queryJobService;

    @PostConstruct
    public void startWatch() {
        // Watch FlinkSessionJob
        k8sClient.resources(FlinkSessionJob.class)
            .inNamespace(config.getNamespace())
            .watch(new Watcher<FlinkSessionJob>() {
                @Override
                public void eventReceived(Action action, FlinkSessionJob resource) {
                    String queryId = resource.getMetadata().getLabels().get("query-id");
                    FlinkJobStatus status = parseStatus(resource);
                    log.info("FlinkSessionJob event: action={}, queryId={}, status={}",
                        action, queryId, status);
                    // 更新 query_job 表状态
                    queryJobService.updateStatusByQueryId(queryId, status);
                }

                @Override
                public void onClose(WatcherException cause) {
                    log.warn("FlinkSessionJob watcher closed, reconnecting...", cause);
                    // 重连逻辑
                }
            });

        // Watch FlinkDeployment（同理）
    }
}
```

### 7. 创建 FlinkCleanupService

`gateway-flink/src/main/java/.../flink/FlinkCleanupService.java`

```java
@Component
@Slf4j
public class FlinkCleanupService {
    @Autowired private FlinkK8sClientService flinkClient;

    /**
     * 清理已完成的 CR
     * 由定时任务调用，清理超过保留时间的 CR
     */
    @Scheduled(fixedDelay = 300000) // 每 5 分钟
    public void cleanupExpiredJobs() {
        // 1. 查询所有带 app=paimon-query 标签的 CR
        // 2. 检查状态为 FINISHED/FAILED/CANCELLED 的
        // 3. 检查结束时间是否超过保留期（默认 1 天）
        // 4. 删除过期 CR
    }
}
```

### 8. 创建 FlinkJobStatus / FlinkJobSpec 模型

```java
@Data
public class FlinkJobStatus {
    private String flinkJobId;
    private String state;        // RUNNING, FINISHED, FAILED, CANCELLED
    private Long startTime;
    private Long updateTime;
    private String errorMessage;
}
```

## 验收标准

1. ✅ Fabric8 K8s Client 能连接集群（in-cluster 或 kubeconfig）
2. ✅ `createPreviewJob()` 能成功创建 FlinkSessionJob CR
3. ✅ `createExportJob()` 能成功创建 FlinkDeployment CR
4. ✅ `getSessionJobStatus()` 能正确解析 CR 状态
5. ✅ `deleteSessionJob()` / `deleteDeployment()` 能删除 CR
6. ✅ FlinkStatusWatcher 能监听 CR 状态变化并更新 query_job 表
7. ✅ FlinkCleanupService 能清理过期 CR
8. ✅ 生成的 CR YAML 与设计文档第 12.3/12.4 节一致
