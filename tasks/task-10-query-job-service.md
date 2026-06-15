# Task 10：实现查询任务管理服务（gateway-job）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 10 |
| 阶段 | 业务服务（第 2 层） |
| 依赖 | Task 03（数据库）、Task 08（SQL 风控）、Task 09（Flink 编排） |
| 对应设计章节 | 第 22 节（状态流转）、第 14.4 节（查询 API）、第 20 节（交互流程） |
| 预估耗时 | 8-10 小时 |

## 目标

实现查询任务的完整生命周期管理：创建 → 分析 → 提交 → 运行 → 完成/失败 → 清理。串联 SQL 风控 → 写 SQL 文件 → 创建 K8s CR → 状态更新的完整链路。

## 执行步骤

### 1. 创建 QueryJobEntity（如 Task 03 未创建）

```java
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@TableName("query_job")
public class QueryJobEntity {
    @TableId(type = IdType.ASSIGN_ID)
    private Long id;
    private String queryId;
    private String userId;
    private String tenantId;
    private String metalake;
    private String catalogName;
    private String schemaName;
    private String queryType;       // PREVIEW / EXPORT / RUNTIME_METADATA
    private String routeType;       // GRAVITINO / SESSION_JOB / APPLICATION_JOB
    private String rawSql;
    private String rewriteSql;
    private String status;          // 状态机见第 22 节
    private String riskLevel;
    private String k8sNamespace;
    private String flinkDeploymentName;
    private String flinkSessionJobName;
    private String flinkJobId;
    private String sqlFilePath;
    private String resultPath;
    private String resultFormat;
    private String errorMessage;
    private LocalDateTime submitTime;
    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
```

### 2. 创建 QueryJobService

`gateway-job/src/main/java/.../job/QueryJobService.java`

```java
@Service
@Slf4j
public class QueryJobService {
    @Autowired private QueryJobMapper queryJobMapper;

    /**
     * 创建任务记录（状态: CREATED）
     */
    public QueryJobEntity createJob(QueryJobEntity job) {
        job.setStatus("CREATED");
        job.setCreatedAt(LocalDateTime.now());
        job.setUpdatedAt(LocalDateTime.now());
        queryJobMapper.insert(job);
        return job;
    }

    /**
     * 根据 queryId 查询任务
     */
    public QueryJobEntity getByQueryId(String queryId) {
        return queryJobMapper.selectOne(
            new LambdaQueryWrapper<QueryJobEntity>()
                .eq(QueryJobEntity::getQueryId, queryId)
        );
    }

    /**
     * 查询任务列表（支持分页、筛选）
     */
    public IPage<QueryJobEntity> listJobs(int page, int size, String userId,
                                            String status, String queryType) {
        LambdaQueryWrapper<QueryJobEntity> wrapper = new LambdaQueryWrapper<>();
        if (userId != null) wrapper.eq(QueryJobEntity::getUserId, userId);
        if (status != null) wrapper.eq(QueryJobEntity::getStatus, status);
        if (queryType != null) wrapper.eq(QueryJobEntity::getQueryType, queryType);
        wrapper.orderByDesc(QueryJobEntity::getCreatedAt);
        return queryJobMapper.selectPage(new Page<>(page, size), wrapper);
    }

    /**
     * 更新任务状态
     */
    public void updateStatus(String queryId, String status) {
        queryJobMapper.update(null,
            new LambdaUpdateWrapper<QueryJobEntity>()
                .eq(QueryJobEntity::getQueryId, queryId)
                .set(QueryJobEntity::getStatus, status)
                .set(QueryJobEntity::getUpdatedAt, LocalDateTime.now())
        );
    }

    /**
     * 根据 K8s CR 状态更新任务状态（由 FlinkStatusWatcher 调用）
     */
    public void updateStatusByQueryId(String queryId, FlinkJobStatus flinkStatus) {
        QueryJobEntity job = getByQueryId(queryId);
        if (job == null) return;

        String newStatus = mapFlinkStatus(flinkStatus.getState());
        job.setStatus(newStatus);
        job.setFlinkJobId(flinkStatus.getFlinkJobId());
        job.setUpdatedAt(LocalDateTime.now());

        if ("FINISHED".equals(newStatus)) {
            job.setEndTime(LocalDateTime.now());
        } else if ("FAILED".equals(newStatus)) {
            job.setEndTime(LocalDateTime.now());
            job.setErrorMessage(flinkStatus.getErrorMessage());
        }

        queryJobMapper.updateById(job);
    }

    private String mapFlinkStatus(String flinkState) {
        return switch (flinkState) {
            case "RUNNING" -> "RUNNING";
            case "FINISHED" -> "FINISHED";
            case "FAILED" -> "FAILED";
            case "CANCELED", "CANCELLING" -> "CANCELLED";
            default -> "RUNNING";
        };
    }
}
```

### 3. 创建 QuerySubmitService（核心提交链路）

`gateway-job/src/main/java/.../job/QuerySubmitService.java`

```java
@Service
@Slf4j
public class QuerySubmitService {
    @Autowired private QueryJobService jobService;
    @Autowired private SqlRiskAnalyzer riskAnalyzer;
    @Autowired private SqlRewriter sqlRewriter;
    @Autowired private FlinkK8sClientService flinkClient;
    @Autowired private ResultPathService resultPathService;
    @Autowired private S3FileService s3FileService;
    @Autowired private AuditEventPublisher auditPublisher;
    @Autowired private UserQueryLimitService limitService;
    @Autowired private TablePolicyService policyService;

    /**
     * 提交查询（核心方法）
     *
     * 完整链路：
     * 1. 创建任务记录 (CREATED)
     * 2. 查询表策略
     * 3. SQL 风险分析 (ANALYZING)
     * 4. 检查并发限制
     * 5. SQL 改写
     * 6. 写 SQL 文件到 S3
     * 7. 创建 K8s CR (SUBMITTED)
     * 8. 更新任务状态
     * 9. 发布审计事件
     */
    @Transactional
    public QueryJobEntity submitQuery(QuerySubmitRequest request) {
        // 1. 创建任务记录
        QueryJobEntity job = QueryJobEntity.builder()
            .queryId(UUID.randomUUID().toString().replace("-", ""))
            .userId(UserContext.getUserId())
            .tenantId(UserContext.getTenantId())
            .metalake(request.getMetalake())
            .catalogName(request.getCatalog())
            .schemaName(request.getSchema())
            .queryType(request.getQueryType())
            .rawSql(request.getSql())
            .build();
        job = jobService.createJob(job);

        try {
            // 2. 更新为 ANALYZING
            jobService.updateStatus(job.getQueryId(), "ANALYZING");

            // 3. 查询表策略
            TablePolicyEntity policy = policyService.getPolicy(
                request.getMetalake(), request.getCatalog(), request.getSchema());

            // 4. SQL 风险分析
            SqlAnalysisResult analysis = riskAnalyzer.analyze(
                request.getSql(), request.getQueryType(), policy);

            if (!analysis.isAccepted()) {
                jobService.updateStatus(job.getQueryId(), "REJECTED");
                job.setRiskLevel("REJECTED");
                job.setErrorMessage(analysis.getRejectReason());
                auditPublisher.publishQueryRejected(job);
                return job;
            }

            // 5. 更新风险等级和路由类型
            job.setRiskLevel(analysis.getRiskLevel().name());
            job.setRouteType(analysis.getRouteType().name());
            job.setRewriteSql(analysis.getRewrittenSql());

            // 6. 检查并发限制
            limitService.checkAndIncrement(UserContext.getUserId(),
                request.getQueryType(), request.getTableKey());

            // 7. SQL 改写（补 LIMIT 等）
            String finalSql = analysis.getRewrittenSql() != null
                ? analysis.getRewrittenSql()
                : request.getSql();

            // 8. 写 SQL 文件到 S3
            String sqlFilePath = resultPathService.getSqlFilePath(job.getQueryId());
            s3FileService.uploadText(sqlFilePath, finalSql);
            job.setSqlFilePath(sqlFilePath);

            // 9. 生成结果路径
            String resultPath = resultPathService.getResultPath(
                job.getQueryId(), request.getQueryType());
            job.setResultPath(resultPath);
            job.setResultFormat("PREVIEW".equals(request.getQueryType()) ? "json" : "parquet");

            // 10. 创建 K8s CR
            jobService.updateStatus(job.getQueryId(), "SUBMITTED");
            if ("SESSION_JOB".equals(job.getRouteType())) {
                String crName = flinkClient.createPreviewJob(
                    job.getQueryId(), sqlFilePath, resultPath);
                job.setFlinkSessionJobName(crName);
            } else if ("APPLICATION_JOB".equals(job.getRouteType())) {
                String crName = flinkClient.createExportJob(
                    job.getQueryId(), sqlFilePath, resultPath);
                job.setFlinkDeploymentName(crName);
            }

            job.setSubmitTime(LocalDateTime.now());

            // 11. 保存最终状态
            queryJobMapper.updateById(job);

            // 12. 发布审计事件
            auditPublisher.publishQuerySubmitted(job);

            return job;

        } catch (Exception e) {
            log.error("Query submit failed: {}", job.getQueryId(), e);
            jobService.updateStatus(job.getQueryId(), "FAILED");
            job.setErrorMessage(e.getMessage());
            return job;
        }
    }
}
```

### 4. 创建 QueryCancelService

```java
@Service
public class QueryCancelService {
    @Autowired private QueryJobService jobService;
    @Autowired private FlinkK8sClientService flinkClient;
    @Autowired private UserQueryLimitService limitService;

    public void cancelQuery(String queryId) {
        QueryJobEntity job = jobService.getByQueryId(queryId);
        if (job == null) throw new QueryNotFoundException(queryId);

        // 只能取消 SUBMITTED / RUNNING 状态的任务
        if (!List.of("SUBMITTED", "RUNNING").contains(job.getStatus())) {
            throw new BusinessException("任务状态不允许取消: " + job.getStatus());
        }

        // 删除 K8s CR
        if (job.getFlinkSessionJobName() != null) {
            flinkClient.deleteSessionJob(job.getFlinkSessionJobName());
        }
        if (job.getFlinkDeploymentName() != null) {
            flinkClient.deleteDeployment(job.getFlinkDeploymentName());
        }

        // 更新状态
        jobService.updateStatus(queryId, "CANCELLED");
        job.setEndTime(LocalDateTime.now());

        // 释放并发计数
        limitService.decrement(job.getUserId(), job.getQueryType(), null);
    }
}
```

### 5. 创建 QueryStatusService

```java
@Service
public class QueryStatusService {
    @Autowired private QueryJobService jobService;
    @Autowired private FlinkK8sClientService flinkClient;

    /**
     * 主动轮询 K8s CR 状态并更新（补充 Watcher 的不足）
     * 由定时任务调用
     */
    @Scheduled(fixedDelay = 10000) // 每 10 秒
    public void pollRunningJobs() {
        // 查询所有 SUBMITTED / RUNNING 状态的任务
        // 对每个任务查询 K8s CR 实际状态
        // 更新 query_job 表
    }
}
```

### 6. 创建 InternalCallbackController

```java
@RestController
@RequestMapping("/internal/query/callback")
@Slf4j
public class InternalCallbackController {
    @Autowired private QueryJobService jobService;
    @Autowired private ResultFileService resultFileService;

    /**
     * QueryRunner 完成回调（无需认证）
     * POST /internal/query/callback
     */
    @PostMapping
    public ApiResponse<Void> callback(@RequestBody CallbackRequest request) {
        log.info("Query callback: queryId={}, status={}", request.getQueryId(), request.getStatus());

        QueryJobEntity job = jobService.getByQueryId(request.getQueryId());
        if (job == null) return ApiResponse.error(404, "任务不存在");

        if ("SUCCESS".equals(request.getStatus())) {
            jobService.updateStatus(request.getQueryId(), "FINISHED");
            job.setEndTime(LocalDateTime.now());
            // 记录结果文件
            if (request.getResultFiles() != null) {
                for (String filePath : request.getResultFiles()) {
                    resultFileService.recordResultFile(request.getQueryId(), filePath,
                        job.getResultFormat());
                }
            }
        } else {
            jobService.updateStatus(request.getQueryId(), "FAILED");
            job.setEndTime(LocalDateTime.now());
            job.setErrorMessage(request.getErrorMessage());
        }

        return ApiResponse.success();
    }
}
```

### 7. 创建 DTO

```java
@Data
public class QuerySubmitRequest {
    private String metalake;
    private String catalog;
    private String schema;
    private String sql;
    private String queryType;     // PREVIEW / EXPORT
    private String tableKey;      // 可选，用于并发限制
}

@Data
public class CallbackRequest {
    private String queryId;
    private String status;        // SUCCESS / FAILED
    private List<String> resultFiles;
    private String errorMessage;
}
```

### 8. 创建 S3FileService（SQL 文件读写）

```java
@Service
public class S3FileService {
    @Autowired private MinioClient minioClient;
    @Value("${minio.bucket}")
    private String bucket;

    public void uploadText(String path, String content) {
        minioClient.putObject(
            PutObjectArgs.builder()
                .bucket(bucket)
                .object(path)
                .stream(new ByteArrayInputStream(content.getBytes()), content.length(), -1)
                .contentType("text/plain")
                .build()
        );
    }

    public String downloadText(String path) {
        InputStream stream = minioClient.getObject(
            GetObjectArgs.builder().bucket(bucket).object(path).build()
        );
        return new String(stream.readAllBytes());
    }
}
```

## 验收标准

1. ✅ 提交 Preview 查询：任务记录创建 → SQL 风控 → 写 SQL 文件 → 创建 FlinkSessionJob → 状态 SUBMITTED
2. ✅ 提交 Export 查询：完整链路 → 创建 FlinkDeployment → 状态 SUBMITTED
3. ✅ 危险 SQL 被拒绝，状态为 REJECTED
4. ✅ 取消任务：删除 K8s CR → 状态 CANCELLED
5. ✅ 内部回调：POST /internal/query/callback 能正确更新任务状态
6. ✅ 任务列表 API 支持分页和筛选
7. ✅ SQL 文件正确写入 MinIO
8. ✅ 并发限制生效
