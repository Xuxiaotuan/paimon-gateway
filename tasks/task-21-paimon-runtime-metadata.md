# Task 21：实现 Paimon 运行态元数据查询 API

## 元信息

| 字段 | 值 |
|---|---|
| ID | 21 |
| 阶段 | 核心后端（第 2 层） |
| 依赖 | Task 01（后端工程结构）、Task 05（Flink Operator）、Task 12（QueryRunner） |
| 对应设计章节 | 第 6.2 节（Paimon System Tables）、第 14.3 节（Paimon API）、第 21 节（缓存策略） |
| 预估耗时 | 6-8 小时 |

## 目标

实现 Paimon System Tables 的查询能力（snapshots/schemas/options/partitions/files），通过 FlinkSessionJob 执行 SQL 查询 Paimon 系统表，带缓存策略。

## Paimon System Tables 说明

Paimon 表的系统表通过 `$` 后缀访问：

```sql
SELECT * FROM my_table$snapshots ORDER BY snapshot_id DESC LIMIT 20;
SELECT * FROM my_table$schemas ORDER BY schema_id DESC LIMIT 20;
SELECT * FROM my_table$options;
SELECT * FROM my_table$partitions LIMIT 100;
SELECT * FROM my_table$files LIMIT 100;
```

## 执行步骤

### 1. 创建 PaimonSystemMetadataService

`gateway-metadata/src/main/java/.../metadata/PaimonSystemMetadataService.java`

```java
@Service
@Slf4j
public class PaimonSystemMetadataService {
    @Autowired private FlinkK8sClientService flinkClient;
    @Autowired private ResultReaderService resultReader;
    @Autowired private MetadataCacheService cacheService;

    /**
     * 查询 Paimon 表的 snapshots
     * 通过 FlinkSessionJob 执行 SQL，结果写 JSON，再读取返回
     */
    public JsonNode querySnapshots(String catalog, String schema,
                                     String table, int limit) {
        String cacheKey = "snapshots:" + catalog + ":" + schema + ":" + table;
        return cacheService.getOrLoad(cacheKey, Duration.ofSeconds(45), () -> {
            String sql = String.format(
                "SELECT * FROM `%s`.`%s`.`%s$snapshots` ORDER BY snapshot_id DESC LIMIT %d",
                catalog, schema, table, limit);
            return executeSystemQuery(sql, "snapshots", catalog, schema, table);
        });
    }

    public JsonNode querySchemas(String catalog, String schema, String table, int limit) {
        String cacheKey = "schemas:" + catalog + ":" + schema + ":" + table;
        return cacheService.getOrLoad(cacheKey, Duration.ofMinutes(5), () -> {
            String sql = String.format(
                "SELECT * FROM `%s`.`%s`.`%s$schemas` ORDER BY schema_id DESC LIMIT %d",
                catalog, schema, table, limit);
            return executeSystemQuery(sql, "schemas", catalog, schema, table);
        });
    }

    public JsonNode queryOptions(String catalog, String schema, String table) {
        String cacheKey = "options:" + catalog + ":" + schema + ":" + table;
        return cacheService.getOrLoad(cacheKey, Duration.ofMinutes(5), () -> {
            String sql = String.format(
                "SELECT * FROM `%s`.`%s`.`%s$options`",
                catalog, schema, table);
            return executeSystemQuery(sql, "options", catalog, schema, table);
        });
    }

    public JsonNode queryPartitions(String catalog, String schema, String table, int limit) {
        String cacheKey = "partitions:" + catalog + ":" + schema + ":" + table;
        return cacheService.getOrLoad(cacheKey, Duration.ofMinutes(3), () -> {
            String sql = String.format(
                "SELECT * FROM `%s`.`%s`.`%s$partitions` LIMIT %d",
                catalog, schema, table, limit);
            return executeSystemQuery(sql, "partitions", catalog, schema, table);
        });
    }

    /**
     * 查询 files（分页，不全量缓存）
     */
    public JsonNode queryFiles(String catalog, String schema, String table,
                                int page, int size) {
        // files 不做全量缓存，直接查询
        String sql = String.format(
            "SELECT * FROM `%s`.`%s`.`%s$files` LIMIT %d OFFSET %d",
            catalog, schema, table, size, (page - 1) * size);
        return executeSystemQuery(sql, "files", catalog, schema, table);
    }

    /**
     * 核心：通过 FlinkSessionJob 执行系统表查询
     *
     * 流程：
     * 1. 生成临时 queryId
     * 2. 写 SQL 文件到 S3
     * 3. 创建 FlinkSessionJob
     * 4. 等待完成（最多 60 秒）
     * 5. 读取 JSON 结果
     * 6. 删除临时 CR 和文件
     */
    private JsonNode executeSystemQuery(String sql, String queryType,
                                          String catalog, String schema, String table) {
        String queryId = "sys-" + queryType + "-" + System.currentTimeMillis();

        try {
            // 1. 写 SQL 文件
            String sqlPath = "sql/" + queryId + ".sql";
            s3FileService.uploadText(sqlPath, sql);

            // 2. 创建 FlinkSessionJob
            String resultPath = "result/" + queryId + "/";
            String crName = flinkClient.createPreviewJob(queryId,
                "s3://" + bucket + "/" + sqlPath,
                "s3://" + bucket + "/" + resultPath);

            // 3. 轮询等待完成（最多 60 秒）
            boolean completed = waitForCompletion(queryId, crName, Duration.ofSeconds(60));

            if (!completed) {
                throw new BusinessException("系统表查询超时: " + queryType);
            }

            // 4. 读取结果
            JsonNode result = resultReader.readJsonResult(queryId);

            // 5. 清理临时资源
            cleanup(queryId, crName, sqlPath, resultPath);

            return result;

        } catch (Exception e) {
            log.error("System table query failed: {} on {}.{}.{}",
                queryType, catalog, schema, table, e);
            throw new BusinessException("查询系统表失败: " + e.getMessage());
        }
    }

    private boolean waitForCompletion(String queryId, String crName, Duration timeout) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            QueryJobEntity job = queryJobService.getByQueryId(queryId);
            if (job != null && List.of("FINISHED", "FAILED").contains(job.getStatus())) {
                return "FINISHED".equals(job.getStatus());
            }
            Thread.sleep(2000);
        }
        return false;
    }

    private void cleanup(String queryId, String crName, String sqlPath, String resultPath) {
        try {
            flinkClient.deleteSessionJob(crName);
            // 延迟删除临时文件（给读取留时间）
            // 或直接同步读取后再删除
        } catch (Exception e) {
            log.warn("Cleanup failed for queryId: {}", queryId, e);
        }
    }
}
```

### 2. 增强 MetadataCacheService 支持泛型缓存

```java
// 在 MetadataCacheService 中新增通用缓存方法
public <T> T getOrLoad(String key, Duration ttl, Supplier<T> loader) {
    Cache<String, Object> cache = Caffeine.newBuilder()
        .expireAfterWrite(ttl)
        .maximumSize(5000)
        .build();
    return (T) cache.get(key, k -> loader.get());
}
```

> 更好的做法是为每种系统表类型创建独立的 Cache 实例，避免缓存互相干扰。

### 3. PaimonController 已在 Task 14 创建

此处确保 5 个 API 正确调用 PaimonSystemMetadataService：

```
GET /api/paimon/{catalog}/{schema}/{table}/snapshots  → querySnapshots()
GET /api/paimon/{catalog}/{schema}/{table}/schemas     → querySchemas()
GET /api/paimon/{catalog}/{schema}/{table}/options     → queryOptions()
GET /api/paimon/{catalog}/{schema}/{table}/partitions  → queryPartitions()
GET /api/paimon/{catalog}/{schema}/{table}/files       → queryFiles()
```

### 4. 缓存策略实现

按照设计文档第 21 节：

| 元数据类型 | 缓存 TTL | 实现方式 |
|---|---|---|
| snapshots | 30-60 秒 | `Duration.ofSeconds(45)` |
| schemas | 5 分钟 | `Duration.ofMinutes(5)` |
| options | 5 分钟 | `Duration.ofMinutes(5)` |
| partitions | 1-5 分钟 | `Duration.ofMinutes(3)` |
| files | 不缓存 | 每次实时查询 |

### 5. 性能优化考虑

MVP 阶段每次系统表查询都会创建 FlinkSessionJob，性能较差。优化方案：

1. **Session Cluster 预热**：常驻 Session Cluster 已就绪，不需要等集群启动
2. **结果缓存**：缓存命中时直接返回，不创建 CR
3. **合并查询**：前端同时请求多个系统表时，可合并为一个 FlinkSessionJob
4. **后续优化**：可考虑直接使用 Paimon Java API 读取元数据（不经过 Flink SQL），但这需要额外引入 Paimon 核心依赖

### 6. 错误处理

```java
// 前端友好的错误信息
{
  "code": 500,
  "message": "查询系统表 snapshots 超时（60秒），表可能文件过多，请稍后重试"
}

// FlinkSessionJob 失败时
{
  "code": 500,
  "message": "查询系统表失败: Table 'xxx$snapshots' does not exist"
}
```

## 验收标准

1. ✅ GET `/api/paimon/.../snapshots` 返回快照列表
2. ✅ GET `/api/paimon/.../schemas` 返回 schema 历史
3. ✅ GET `/api/paimon/.../options` 返回表配置
4. ✅ GET `/api/paimon/.../partitions` 返回分区列表
5. ✅ GET `/api/paimon/.../files` 返回文件列表（分页）
6. ✅ 缓存生效：相同查询在 TTL 内不重复创建 FlinkSessionJob
7. ✅ 查询超时（60 秒）正确处理
8. ✅ 系统表不存在时返回友好错误
9. ✅ 查询完成后临时 CR 和文件被清理
