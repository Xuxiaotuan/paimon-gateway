# Task 13：实现表策略管理与审计日志服务

## 元信息

| 字段 | 值 |
|---|---|
| ID | 13 |
| 阶段 | 业务服务（第 2 层） |
| 依赖 | Task 03（数据库）、Task 06（认证服务） |
| 对应设计章节 | 第 9 节（风控规则依赖策略）、第 14.5/14.6 节（策略/审计 API） |
| 预估耗时 | 6-8 小时 |

## 目标

实现表级查询策略的 CRUD、用户并发限制、审计日志记录，为 SQL 风控提供策略数据源。

## 执行步骤

### 1. 创建 TablePolicyService

`gateway-policy/src/main/java/.../policy/TablePolicyService.java`

```java
@Service
@Slf4j
public class TablePolicyService {
    @Autowired private TablePolicyMapper policyMapper;

    /**
     * 获取表策略（供 SQL 风控使用）
     * 如无策略记录，返回默认策略
     */
    public TablePolicyEntity getPolicy(String metalake, String catalog,
                                         String schema, String table) {
        TablePolicyEntity policy = policyMapper.selectOne(
            new LambdaQueryWrapper<TablePolicyEntity>()
                .eq(TablePolicyEntity::getMetalake, metalake)
                .eq(TablePolicyEntity::getCatalogName, catalog)
                .eq(TablePolicyEntity::getSchemaName, schema)
                .eq(TablePolicyEntity::getTableName, table)
        );
        if (policy == null) {
            return buildDefaultPolicy(metalake, catalog, schema, table);
        }
        return policy;
    }

    /**
     * 查询所有策略（管理页面用）
     */
    public IPage<TablePolicyEntity> listPolicies(int page, int size, String keyword) {
        LambdaQueryWrapper<TablePolicyEntity> wrapper = new LambdaQueryWrapper<>();
        if (keyword != null && !keyword.isEmpty()) {
            wrapper.and(w -> w
                .like(TablePolicyEntity::getTableName, keyword)
                .or().like(TablePolicyEntity::getSchemaName, keyword)
            );
        }
        wrapper.orderByDesc(TablePolicyEntity::getUpdatedAt);
        return policyMapper.selectPage(new Page<>(page, size), wrapper);
    }

    /**
     * 创建或更新策略
     */
    @Transactional
    public TablePolicyEntity savePolicy(TablePolicyEntity policy) {
        // 唯一键检查：metalake + catalog + schema + table
        TablePolicyEntity existing = policyMapper.selectOne(
            new LambdaQueryWrapper<TablePolicyEntity>()
                .eq(TablePolicyEntity::getMetalake, policy.getMetalake())
                .eq(TablePolicyEntity::getCatalogName, policy.getCatalogName())
                .eq(TablePolicyEntity::getSchemaName, policy.getSchemaName())
                .eq(TablePolicyEntity::getTableName, policy.getTableName())
        );
        if (existing != null) {
            policy.setId(existing.getId());
            policy.setUpdatedAt(LocalDateTime.now());
            policyMapper.updateById(policy);
        } else {
            policy.setCreatedAt(LocalDateTime.now());
            policy.setUpdatedAt(LocalDateTime.now());
            policyMapper.insert(policy);
        }
        return policy;
    }

    /**
     * 删除策略
     */
    public void deletePolicy(Long id) {
        policyMapper.deleteById(id);
    }

    /**
     * 构建默认策略
     */
    private TablePolicyEntity buildDefaultPolicy(String metalake, String catalog,
                                                   String schema, String table) {
        return TablePolicyEntity.builder()
            .metalake(metalake)
            .catalogName(catalog)
            .schemaName(schema)
            .tableName(table)
            .tableLevel("NORMAL")
            .previewEnabled(true)
            .exportEnabled(true)
            .requirePartitionFilter(false)
            .previewMaxLimit(100)
            .previewTimeoutSeconds(30)
            .exportTimeoutMinutes(30)
            .maxGroupByKeys(5)
            .maxJoinTables(2)
            .build();
    }
}
```

### 2. 创建 UserQueryLimitService

```java
@Service
public class UserQueryLimitService {
    @Autowired private QueryLimitCounterMapper counterMapper;

    private static final int MAX_RUNNING_PREVIEW = 2;
    private static final int MAX_RUNNING_EXPORT = 2;

    /**
     * 检查并发限制，如果超限则抛异常，否则增加计数
     */
    public void checkAndIncrement(String userId, String queryType, String tableKey) {
        String key = (tableKey != null) ? tableKey : "__user_level__";

        QueryLimitCounterEntity counter = getOrCreateCounter(userId, key);

        if ("PREVIEW".equals(queryType)) {
            if (counter.getRunningPreviewCount() >= MAX_RUNNING_PREVIEW) {
                throw new BusinessException("Preview 查询并发已达上限 (" + MAX_RUNNING_PREVIEW + ")");
            }
            counter.setRunningPreviewCount(counter.getRunningPreviewCount() + 1);
        } else if ("EXPORT".equals(queryType)) {
            if (counter.getRunningExportCount() >= MAX_RUNNING_EXPORT) {
                throw new BusinessException("Export 查询并发已达上限 (" + MAX_RUNNING_EXPORT + ")");
            }
            counter.setRunningExportCount(counter.getRunningExportCount() + 1);
        }

        counter.setUpdatedAt(LocalDateTime.now());
        counterMapper.updateById(counter);
    }

    /**
     * 任务结束时释放计数
     */
    public void decrement(String userId, String queryType, String tableKey) {
        String key = (tableKey != null) ? tableKey : "__user_level__";
        QueryLimitCounterEntity counter = getOrCreateCounter(userId, key);

        if ("PREVIEW".equals(queryType)) {
            counter.setRunningPreviewCount(Math.max(0, counter.getRunningPreviewCount() - 1));
        } else if ("EXPORT".equals(queryType)) {
            counter.setRunningExportCount(Math.max(0, counter.getRunningExportCount() - 1));
        }

        counter.setUpdatedAt(LocalDateTime.now());
        counterMapper.updateById(counter);
    }

    private QueryLimitCounterEntity getOrCreateCounter(String userId, String tableKey) {
        QueryLimitCounterEntity counter = counterMapper.selectOne(
            new LambdaQueryWrapper<QueryLimitCounterEntity>()
                .eq(QueryLimitCounterEntity::getUserId, userId)
                .eq(QueryLimitCounterEntity::getTableKey, tableKey)
        );
        if (counter == null) {
            counter = QueryLimitCounterEntity.builder()
                .userId(userId)
                .tableKey(tableKey)
                .runningPreviewCount(0)
                .runningExportCount(0)
                .updatedAt(LocalDateTime.now())
                .build();
            counterMapper.insert(counter);
        }
        return counter;
    }
}
```

### 3. 创建 AuditEventPublisher（Spring Event 机制）

```java
@Component
public class AuditEventPublisher {
    @Autowired private ApplicationEventPublisher eventPublisher;

    public void publishQuerySubmitted(QueryJobEntity job) {
        publish(job, "QUERY_SUBMIT", "SUCCESS", null);
    }

    public void publishQueryRejected(QueryJobEntity job) {
        publish(job, "QUERY_REJECT", "FAILURE", job.getErrorMessage());
    }

    public void publishQueryFinished(QueryJobEntity job) {
        publish(job, "QUERY_FINISH", "SUCCESS", null);
    }

    public void publishQueryFailed(QueryJobEntity job) {
        publish(job, "QUERY_FAIL", "FAILURE", job.getErrorMessage());
    }

    public void publishQueryCancelled(QueryJobEntity job) {
        publish(job, "QUERY_CANCEL", "SUCCESS", null);
    }

    private void publish(QueryJobEntity job, String action, String status, String message) {
        AuditEvent event = AuditEvent.builder()
            .queryId(job.getQueryId())
            .userId(job.getUserId())
            .tenantId(job.getTenantId())
            .action(action)
            .metalake(job.getMetalake())
            .catalogName(job.getCatalogName())
            .schemaName(job.getSchemaName())
            .sqlDigest(SqlDigestUtils.digest(job.getRawSql()))
            .clientIp(getClientIp())
            .status(status)
            .message(message)
            .createdAt(LocalDateTime.now())
            .build();
        eventPublisher.publishEvent(event);
    }

    private String getClientIp() {
        // 从 RequestContextHolder 获取客户端 IP
        ServletRequestAttributes attrs = (ServletRequestAttributes)
            RequestContextHolder.getRequestAttributes();
        return attrs != null ? attrs.getRequest().getRemoteAddr() : "unknown";
    }
}
```

### 4. 创建 AuditEventListener

```java
@Component
@Slf4j
public class AuditEventListener {
    @Autowired private QueryAuditMapper auditMapper;

    @EventListener
    @Async
    public void handleAuditEvent(AuditEvent event) {
        QueryAuditEntity entity = QueryAuditEntity.builder()
            .queryId(event.getQueryId())
            .userId(event.getUserId())
            .tenantId(event.getTenantId())
            .action(event.getAction())
            .metalake(event.getMetalake())
            .catalogName(event.getCatalogName())
            .schemaName(event.getSchemaName())
            .sqlDigest(event.getSqlDigest())
            .clientIp(event.getClientIp())
            .status(event.getStatus())
            .message(event.getMessage())
            .createdAt(LocalDateTime.now())
            .build();
        auditMapper.insert(entity);
        log.info("Audit recorded: action={}, queryId={}, user={}",
            event.getAction(), event.getQueryId(), event.getUserId());
    }
}
```

### 5. 创建 PolicyController

```java
@RestController
@RequestMapping("/api/policies/table")
public class PolicyController {
    @Autowired private TablePolicyService policyService;

    @GetMapping
    public ApiResponse<PageResponse<TableVO>> list(
        @RequestParam(defaultValue = "1") int page,
        @RequestParam(defaultValue = "20") int size,
        @RequestParam(required = false) String keyword) {
        IPage<TablePolicyEntity> result = policyService.listPolicies(page, size, keyword);
        return ApiResponse.success(PageResponse.from(result));
    }

    @PostMapping
    public ApiResponse<TablePolicyVO> create(@RequestBody @Valid TablePolicyRequest request) {
        TablePolicyEntity entity = convertToEntity(request);
        entity = policyService.savePolicy(entity);
        return ApiResponse.success(convertToVO(entity));
    }

    @PutMapping("/{id}")
    public ApiResponse<TablePolicyVO> update(@PathVariable Long id,
                                               @RequestBody @Valid TablePolicyRequest request) {
        TablePolicyEntity entity = convertToEntity(request);
        entity.setId(id);
        entity = policyService.savePolicy(entity);
        return ApiResponse.success(convertToVO(entity));
    }

    @DeleteMapping("/{id}")
    public ApiResponse<Void> delete(@PathVariable Long id) {
        policyService.deletePolicy(id);
        return ApiResponse.success();
    }
}
```

### 6. 创建 AuditController

```java
@RestController
@RequestMapping("/api/audit")
public class AuditController {
    @Autowired private QueryAuditMapper auditMapper;

    @GetMapping("/queries")
    public ApiResponse<PageResponse<AuditVO>> list(
        @RequestParam(defaultValue = "1") int page,
        @RequestParam(defaultValue = "20") int size,
        @RequestParam(required = false) String userId,
        @RequestParam(required = false) String action,
        @RequestParam(required = false) String tableName,
        @RequestParam(required = false) String status,
        @RequestParam(required = false) String startTime,
        @RequestParam(required = false) String endTime) {

        LambdaQueryWrapper<QueryAuditEntity> wrapper = new LambdaQueryWrapper<>();
        if (userId != null) wrapper.eq(QueryAuditEntity::getUserId, userId);
        if (action != null) wrapper.eq(QueryAuditEntity::getAction, action);
        if (tableName != null) wrapper.like(QueryAuditEntity::getTableName, tableName);
        if (status != null) wrapper.eq(QueryAuditEntity::getStatus, status);
        if (startTime != null) wrapper.ge(QueryAuditEntity::getCreatedAt, LocalDateTime.parse(startTime));
        if (endTime != null) wrapper.le(QueryAuditEntity::getCreatedAt, LocalDateTime.parse(endTime));
        wrapper.orderByDesc(QueryAuditEntity::getCreatedAt);

        IPage<QueryAuditEntity> result = auditMapper.selectPage(new Page<>(page, size), wrapper);
        return ApiResponse.success(PageResponse.from(result));
    }

    @GetMapping("/queries/{queryId}")
    public ApiResponse<List<AuditVO>> getByQueryId(@PathVariable String queryId) {
        List<QueryAuditEntity> records = auditMapper.selectList(
            new LambdaQueryWrapper<QueryAuditEntity>()
                .eq(QueryAuditEntity::getQueryId, queryId)
                .orderByDesc(QueryAuditEntity::getCreatedAt)
        );
        return ApiResponse.success(records.stream().map(this::convertToVO).toList());
    }
}
```

### 7. 创建 DTO / Entity

```java
@Data
public class TablePolicyRequest {
    @NotBlank private String metalake;
    @NotBlank private String catalogName;
    @NotBlank private String schemaName;
    @NotBlank private String tableName;
    private String tableLevel = "NORMAL";
    private String partitionKeys;
    private Boolean previewEnabled = true;
    private Boolean exportEnabled = true;
    private Boolean requirePartitionFilter = false;
    private Integer previewMaxLimit = 100;
    private Integer previewTimeoutSeconds = 30;
    private Integer exportTimeoutMinutes = 30;
    private Integer maxScanPartitions;
    private Integer maxGroupByKeys = 5;
    private Integer maxJoinTables = 2;
}

@Data
public class AuditEvent {
    private String queryId;
    private String userId;
    private String tenantId;
    private String action;
    private String metalake;
    private String catalogName;
    private String schemaName;
    private String sqlDigest;
    private String clientIp;
    private String status;
    private String message;
    private LocalDateTime createdAt;
}
```

## 验收标准

1. ✅ POST /api/policies/table 创建策略成功
2. ✅ PUT /api/policies/table/{id} 更新策略成功
3. ✅ DELETE /api/policies/table/{id} 删除策略成功
4. ✅ GET /api/policies/table 列表支持分页和关键字搜索
5. ✅ 查询不存在的表时返回默认策略
6. ✅ 并发限制生效（超过 MAX_RUNNING_PREVIEW 抛异常）
7. ✅ 任务提交/完成/失败/取消时自动写审计日志
8. ✅ GET /api/audit/queries 支持多条件筛选
9. ✅ 审计写入使用 @Async 异步，不阻塞主流程
