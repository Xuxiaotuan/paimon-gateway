# Task 14：实现查询 API 控制层（explain/preview/export/jobs）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 14 |
| 阶段 | API 聚合层（第 3 层） |
| 依赖 | Task 07（元数据）、Task 08（SQL 风控）、Task 10（任务管理）、Task 11（结果管理）、Task 13（策略/审计） |
| 对应设计章节 | 第 14.4 节（查询 API）、第 20 节（交互流程） |
| 预估耗时 | 6-8 小时 |

## 目标

实现查询模块的核心 Controller，串联 SQL 风控 → 任务创建 → K8s CR 提交 → 结果返回的完整链路，为前端提供 8 个 API。

## 执行步骤

### 1. 创建 QueryController

`gateway-api/src/main/java/.../controller/QueryController.java`

```java
@RestController
@RequestMapping("/api/query")
@Slf4j
public class QueryController {

    @Autowired private SqlRiskAnalyzer riskAnalyzer;
    @Autowired private QuerySubmitService submitService;
    @Autowired private QueryCancelService cancelService;
    @Autowired private QueryJobService jobService;
    @Autowired private ResultReaderService resultReader;
    @Autowired private ResultDownloadService downloadService;
    @Autowired private TablePolicyService policyService;
    @Autowired private AuditEventPublisher auditPublisher;

    // ============================================
    // POST /api/query/explain — SQL Explain 分析
    // ============================================
    @PostMapping("/explain")
    public ApiResponse<SqlAnalysisResultVO> explain(@RequestBody @Valid ExplainRequest request) {
        // 1. 查询表策略
        TablePolicyEntity policy = policyService.getPolicy(
            request.getMetalake(), request.getCatalog(),
            request.getSchema(), extractFirstTable(request.getSql()));

        // 2. SQL 风险分析（不实际提交）
        SqlAnalysisResult result = riskAnalyzer.analyze(
            request.getSql(), request.getQueryType(), policy);

        // 3. 组装返回
        SqlAnalysisResultVO vo = new SqlAnalysisResultVO();
        vo.setAccepted(result.isAccepted());
        vo.setRejectReason(result.getRejectReason());
        vo.setRiskLevel(result.getRiskLevel().name());
        vo.setRouteType(result.getRouteType() != null ? result.getRouteType().name() : null);
        vo.setRewrittenSql(result.getRewrittenSql());
        vo.setRiskItems(result.getRiskItems().stream()
            .map(r -> new RiskItemVO(r.getLevel().name(), r.getMessage()))
            .toList());

        // 记录审计
        auditPublisher.publishExplainQuery(UserContext.getUserId(), request);

        return ApiResponse.success(vo);
    }

    // ============================================
    // POST /api/query/preview — 提交 Preview 查询
    // ============================================
    @PostMapping("/preview")
    public ApiResponse<QueryJobVO> preview(@RequestBody @Valid PreviewRequest request) {
        QuerySubmitRequest submitRequest = QuerySubmitRequest.builder()
            .metalake(request.getMetalake())
            .catalog(request.getCatalog())
            .schema(request.getSchema())
            .sql(request.getSql())
            .queryType("PREVIEW")
            .build();

        QueryJobEntity job = submitService.submitQuery(submitRequest);
        return ApiResponse.success(convertToVO(job));
    }

    // ============================================
    // POST /api/query/export — 提交 Export 查询
    // ============================================
    @PostMapping("/export")
    public ApiResponse<QueryJobVO> export(@RequestBody @Valid ExportRequest request) {
        QuerySubmitRequest submitRequest = QuerySubmitRequest.builder()
            .metalake(request.getMetalake())
            .catalog(request.getCatalog())
            .schema(request.getSchema())
            .sql(request.getSql())
            .queryType("EXPORT")
            .build();

        QueryJobEntity job = submitService.submitQuery(submitRequest);
        return ApiResponse.success(convertToVO(job));
    }

    // ============================================
    // GET /api/query/jobs — 任务列表
    // ============================================
    @GetMapping("/jobs")
    public ApiResponse<PageResponse<QueryJobVO>> listJobs(
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "20") int size,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) String queryType) {
        String userId = UserContext.getUserId();
        IPage<QueryJobEntity> result = jobService.listJobs(page, size, userId, status, queryType);

        PageResponse<QueryJobVO> response = new PageResponse<>();
        response.setTotal(result.getTotal());
        response.setPage(result.getCurrent());
        response.setSize(result.getSize());
        response.setData(result.getRecords().stream().map(this::convertToVO).toList());

        return ApiResponse.success(response);
    }

    // ============================================
    // GET /api/query/jobs/{queryId} — 任务详情
    // ============================================
    @GetMapping("/jobs/{queryId}")
    public ApiResponse<QueryJobDetailVO> getJobDetail(@PathVariable String queryId) {
        QueryJobEntity job = jobService.getByQueryId(queryId);
        if (job == null) return ApiResponse.error(404, "任务不存在");

        QueryJobDetailVO detail = new QueryJobDetailVO();
        // 基本信息
        detail.setQueryId(job.getQueryId());
        detail.setUserId(job.getUserId());
        detail.setQueryType(job.getQueryType());
        detail.setRouteType(job.getRouteType());
        detail.setStatus(job.getStatus());
        detail.setRiskLevel(job.getRiskLevel());

        // SQL 信息
        detail.setRawSql(job.getRawSql());
        detail.setRewriteSql(job.getRewriteSql());

        // K8s 信息
        detail.setFlinkDeploymentName(job.getFlinkDeploymentName());
        detail.setFlinkSessionJobName(job.getFlinkSessionJobName());
        detail.setFlinkJobId(job.getFlinkJobId());
        detail.setK8sNamespace(job.getK8sNamespace());

        // 结果信息
        detail.setResultPath(job.getResultPath());
        detail.setResultFormat(job.getResultFormat());
        detail.setErrorMessage(job.getErrorMessage());

        // 时间信息
        detail.setSubmitTime(job.getSubmitTime());
        detail.setStartTime(job.getStartTime());
        detail.setEndTime(job.getEndTime());
        detail.setCreatedAt(job.getCreatedAt());

        return ApiResponse.success(detail);
    }

    // ============================================
    // POST /api/query/jobs/{queryId}/cancel — 取消任务
    // ============================================
    @PostMapping("/jobs/{queryId}/cancel")
    public ApiResponse<Void> cancelJob(@PathVariable String queryId) {
        cancelService.cancelQuery(queryId);
        return ApiResponse.success();
    }

    // ============================================
    // GET /api/query/jobs/{queryId}/result — 查看结果
    // ============================================
    @GetMapping("/jobs/{queryId}/result")
    public ApiResponse<QueryResultVO> getResult(@PathVariable String queryId) {
        QueryJobEntity job = jobService.getByQueryId(queryId);
        if (job == null) return ApiResponse.error(404, "任务不存在");

        if (!"FINISHED".equals(job.getStatus())) {
            return ApiResponse.error(400, "任务尚未完成，无法查看结果");
        }

        QueryResultVO result = new QueryResultVO();
        if ("json".equals(job.getResultFormat())) {
            // Preview 结果：直接读 JSON
            JsonNode data = resultReader.readJsonResult(queryId);
            result.setData(data);
            result.setFormat("json");
        } else {
            // Export 结果：返回文件列表
            List<ResultFileEntity> files = resultReader.getResultInfo(queryId);
            result.setFiles(files.stream().map(f -> {
                ResultFileVO vo = new ResultFileVO();
                vo.setFilePath(f.getFilePath());
                vo.setFileFormat(f.getFileFormat());
                vo.setFileSize(f.getFileSize());
                vo.setRowCount(f.getRowCount());
                return vo;
            }).toList());
        }

        return ApiResponse.success(result);
    }

    // ============================================
    // GET /api/query/jobs/{queryId}/download — 下载结果
    // ============================================
    @GetMapping("/jobs/{queryId}/download")
    public ApiResponse<DownloadVO> download(@PathVariable String queryId) {
        QueryJobEntity job = jobService.getByQueryId(queryId);
        if (job == null) return ApiResponse.error(404, "任务不存在");

        if (!"FINISHED".equals(job.getStatus())) {
            return ApiResponse.error(400, "任务尚未完成，无法下载");
        }

        String downloadUrl = downloadService.generateDownloadUrl(
            queryId, job.getResultFormat());

        DownloadVO vo = new DownloadVO();
        vo.setDownloadUrl(downloadUrl);
        vo.setFileName(queryId + "." + job.getResultFormat());
        vo.setExpiresIn(3600);
        return ApiResponse.success(vo);
    }

    // ============================================
    // 辅助方法
    // ============================================
    private QueryJobVO convertToVO(QueryJobEntity entity) {
        QueryJobVO vo = new QueryJobVO();
        BeanUtils.copyProperties(entity, vo);
        return vo;
    }

    private String extractFirstTable(String sql) {
        // 简单提取第一个表名
    }
}
```

### 2. 创建 PaimonController（运行态元数据 API）

```java
@RestController
@RequestMapping("/api/paimon")
public class PaimonController {
    @Autowired private PaimonSystemMetadataService paimonService;

    @GetMapping("/{catalog}/{schema}/{table}/snapshots")
    public ApiResponse<?> getSnapshots(
            @PathVariable String catalog, @PathVariable String schema,
            @PathVariable String table,
            @RequestParam(defaultValue = "20") int limit) {
        return ApiResponse.success(paimonService.querySnapshots(catalog, schema, table, limit));
    }

    @GetMapping("/{catalog}/{schema}/{table}/schemas")
    public ApiResponse<?> getSchemas(...) { ... }

    @GetMapping("/{catalog}/{schema}/{table}/options")
    public ApiResponse<?> getOptions(...) { ... }

    @GetMapping("/{catalog}/{schema}/{table}/partitions")
    public ApiResponse<?> getPartitions(...) { ... }

    @GetMapping("/{catalog}/{schema}/{table}/files")
    public ApiResponse<?> getFiles(
            @PathVariable String catalog, @PathVariable String schema,
            @PathVariable String table,
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "100") int size) {
        return ApiResponse.success(paimonService.queryFiles(catalog, schema, table, page, size));
    }
}
```

### 3. 创建所有 DTO / VO 类

```
gateway-api/src/main/java/.../dto/
├── ExplainRequest.java       // { metalake, catalog, schema, sql, queryType }
├── PreviewRequest.java       // { metalake, catalog, schema, sql }
├── ExportRequest.java        // { metalake, catalog, schema, sql }
├── SqlAnalysisResultVO.java  // { accepted, rejectReason, riskLevel, routeType, rewrittenSql, riskItems }
├── RiskItemVO.java           // { level, message }
├── QueryJobVO.java           // 任务列表项
├── QueryJobDetailVO.java     // 任务详情（含完整信息）
├── QueryResultVO.java        // { data, files, format }
├── ResultFileVO.java         // { filePath, fileFormat, fileSize, rowCount }
├── DownloadVO.java           // { downloadUrl, fileName, expiresIn }
```

### 4. 创建 ApiResponse 统一响应

```java
@Data
public class ApiResponse<T> {
    private int code;
    private String message;
    private T data;

    public static <T> ApiResponse<T> success() {
        return success(null);
    }

    public static <T> ApiResponse<T> success(T data) {
        ApiResponse<T> resp = new ApiResponse<>();
        resp.setCode(200);
        resp.setMessage("success");
        resp.setData(data);
        return resp;
    }

    public static <T> ApiResponse<T> error(int code, String message) {
        ApiResponse<T> resp = new ApiResponse<>();
        resp.setCode(code);
        resp.setMessage(message);
        return resp;
    }
}
```

### 5. 全局异常处理

`gateway-common/src/main/java/.../exception/GlobalExceptionHandler.java`

```java
@RestControllerAdvice
@Slf4j
public class GlobalExceptionHandler {

    @ExceptionHandler(SqlRejectedException.class)
    public ApiResponse<Void> handleSqlRejected(SqlRejectedException e) {
        return ApiResponse.error(400, e.getMessage());
    }

    @ExceptionHandler(BusinessException.class)
    public ApiResponse<Void> handleBusiness(BusinessException e) {
        return ApiResponse.error(400, e.getMessage());
    }

    @ExceptionHandler(QueryNotFoundException.class)
    public ApiResponse<Void> handleQueryNotFound(QueryNotFoundException e) {
        return ApiResponse.error(404, e.getMessage());
    }

    @ExceptionHandler(Exception.class)
    public ApiResponse<Void> handleUnknown(Exception e) {
        log.error("Unexpected error", e);
        return ApiResponse.error(500, "服务器内部错误");
    }
}
```

### 6. 配置 CORS

```java
@Configuration
public class WebConfig implements WebMvcConfigurer {
    @Override
    public void addCorsMappings(CorsRegistry registry) {
        registry.addMapping("/**")
            .allowedOrigins("http://localhost:3000")
            .allowedMethods("GET", "POST", "PUT", "DELETE", "OPTIONS")
            .allowedHeaders("*")
            .allowCredentials(true);
    }
}
```

## 验收标准

1. ✅ POST /api/query/explain 返回 SQL 分析结果（风险等级、改写 SQL、路由类型）
2. ✅ POST /api/query/preview 提交 Preview 查询，返回任务信息（状态 SUBMITTED）
3. ✅ POST /api/query/export 提交 Export 查询，返回任务信息
4. ✅ GET /api/query/jobs 返回当前用户的任务列表（支持分页筛选）
5. ✅ GET /api/query/jobs/{queryId} 返回任务详情（含原始 SQL、K8s 信息）
6. ✅ POST /api/query/jobs/{queryId}/cancel 取消任务
7. ✅ GET /api/query/jobs/{queryId}/result 返回查询结果（JSON 预览 / 文件列表）
8. ✅ GET /api/query/jobs/{queryId}/download 返回 presigned 下载链接
9. ✅ 危险 SQL 被正确拒绝（返回 400 + 原因）
10. ✅ 全局异常处理：业务异常返回友好信息，未知异常返回 500
11. ✅ CORS 配置正确，前端可跨域调用
