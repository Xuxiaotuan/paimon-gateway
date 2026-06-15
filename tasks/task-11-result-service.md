# Task 11：实现查询结果管理服务（gateway-result）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 11 |
| 阶段 | 业务服务（第 2 层） |
| 依赖 | Task 10（查询任务管理） |
| 对应设计章节 | 第 14.4 节（结果 API）、第 7.4/7.5 节（结果格式） |
| 预估耗时 | 4-6 小时 |

## 目标

实现结果文件路径管理、小结果读取（JSON 预览）、大结果下载链接生成、过期结果自动清理。

## 执行步骤

### 1. 创建 ResultPathService

`gateway-result/src/main/java/.../result/ResultPathService.java`

```java
@Service
public class ResultPathService {
    @Value("${minio.bucket}")
    private String bucket;

    /**
     * SQL 文件存放路径
     * 格式: sql/{queryId}.sql
     */
    public String getSqlFilePath(String queryId) {
        return "sql/" + queryId + ".sql";
    }

    /**
     * 结果文件目录路径
     * Preview: result/{queryId}/
     * Export:  export/{queryId}/
     */
    public String getResultPath(String queryId, String queryType) {
        if ("EXPORT".equals(queryType)) {
            return "export/" + queryId + "/";
        }
        return "result/" + queryId + "/";
    }

    /**
     * 结果文件完整路径（单个文件）
     * Preview: result/{queryId}/data.json
     * Export:  export/{queryId}/part-0000.parquet
     */
    public String getResultFilePath(String queryId, String format) {
        String ext = switch (format) {
            case "json" -> "data.json";
            case "csv" -> "data.csv";
            case "parquet" -> "part-0000.parquet";
            default -> "data.bin";
        };
        String dir = "parquet".equals(format) || "csv".equals(format)
            ? "export/" : "result/";
        return dir + queryId + "/" + ext;
    }
}
```

### 2. 创建 ResultReaderService

```java
@Service
@Slf4j
public class ResultReaderService {
    @Autowired private MinioClient minioClient;
    @Autowired private ResultPathService pathService;
    @Value("${minio.bucket}")
    private String bucket;

    /**
     * 读取 Preview 小结果（JSON）返回前端
     * 限制最大 10MB
     */
    public JsonNode readJsonResult(String queryId) {
        String path = pathService.getResultFilePath(queryId, "json");
        try {
            InputStream stream = minioClient.getObject(
                GetObjectArgs.builder().bucket(bucket).object(path).build()
            );
            byte[] bytes = stream.readAllBytes();
            if (bytes.length > 10 * 1024 * 1024) {
                throw new BusinessException("结果文件超过 10MB，请使用下载功能");
            }
            return new ObjectMapper().readTree(bytes);
        } catch (ErrorResponseException e) {
            throw new BusinessException("结果文件不存在: " + queryId);
        } catch (IOException e) {
            throw new BusinessException("读取结果失败: " + e.getMessage());
        }
    }

    /**
     * 读取 CSV 结果的前 N 行（用于预览）
     */
    public List<Map<String, String>> readCsvPreview(String queryId, int maxRows) {
        String path = pathService.getResultFilePath(queryId, "csv");
        // 读取 CSV，解析为 List<Map>，最多返回 maxRows 行
    }

    /**
     * 获取结果文件的元信息（大小、行数）
     */
    public ResultFileInfo getResultInfo(String queryId) {
        // 从 result_file 表查询
    }
}
```

### 3. 创建 ResultDownloadService

```java
@Service
public class ResultDownloadService {
    @Autowired private MinioClient minioClient;
    @Autowired private ResultPathService pathService;
    @Value("${minio.bucket}")
    private String bucket;

    /**
     * 生成 MinIO Presigned URL（临时下载链接）
     * 有效期默认 1 小时
     */
    public String generateDownloadUrl(String queryId, String format) {
        String filePath = pathService.getResultFilePath(queryId, format);
        try {
            return minioClient.getPresignedObjectUrl(
                GetPresignedObjectUrlArgs.builder()
                    .bucket(bucket)
                    .object(filePath)
                    .method(Method.GET)
                    .expiry(3600) // 1 小时
                    .build()
            );
        } catch (Exception e) {
            throw new BusinessException("生成下载链接失败: " + e.getMessage());
        }
    }

    /**
     * 生成导出结果的打包下载链接（多文件时打包为 zip）
     */
    public String generateExportDownloadUrl(String queryId) {
        // 查询 export/{queryId}/ 下所有文件
        // 如果只有一个文件，直接返回 presigned URL
        // 如果多个文件，先打包成 zip 再返回
    }
}
```

### 4. 创建 ResultCleanupService

```java
@Component
@Slf4j
public class ResultCleanupService {
    @Autowired private MinioClient minioClient;
    @Autowired private QueryJobMapper jobMapper;
    @Autowired private ResultFileMapper resultFileMapper;
    @Value("${minio.bucket}")
    private String bucket;

    /**
     * 定时清理过期结果文件（默认 7 天）
     */
    @Scheduled(cron = "0 0 3 * * ?") // 每天凌晨 3 点
    public void cleanupExpiredResults() {
        LocalDateTime expireTime = LocalDateTime.now().minusDays(7);

        // 1. 查询 7 天前完成的任务
        List<QueryJobEntity> expiredJobs = jobMapper.selectList(
            new LambdaQueryWrapper<QueryJobEntity>()
                .in(QueryJobEntity::getStatus, "FINISHED", "FAILED", "CANCELLED")
                .lt(QueryJobEntity::getEndTime, expireTime)
                .ne(QueryJobEntity::getStatus, "CLEANED")
        );

        for (QueryJobEntity job : expiredJobs) {
            try {
                // 2. 删除 MinIO 中的结果文件
                deleteObjects(job.getResultPath());

                // 3. 删除 SQL 文件
                if (job.getSqlFilePath() != null) {
                    deleteObjects(job.getSqlFilePath());
                }

                // 4. 更新任务状态为 CLEANED
                job.setStatus("CLEANED");
                jobMapper.updateById(job);

                // 5. 删除 result_file 记录
                resultFileMapper.delete(
                    new LambdaQueryWrapper<ResultFileEntity>()
                        .eq(ResultFileEntity::getQueryId, job.getQueryId())
                );

                log.info("Cleaned up result for queryId: {}", job.getQueryId());
            } catch (Exception e) {
                log.error("Failed to cleanup result for queryId: {}", job.getQueryId(), e);
            }
        }
    }

    private void deleteObjects(String path) {
        // 列出 path 下所有对象并删除
        Iterable<ResultItem> items = minioClient.listObjects(
            ListObjectsArgs.builder().bucket(bucket).prefix(path).recursive(true).build()
        );
        for (ResultItem item : items) {
            minioClient.removeObject(
                RemoveObjectArgs.builder().bucket(bucket).object(item.get()).build()
            );
        }
    }
}
```

### 5. 创建 ResultFileEntity 和 Mapper

```java
@Data
@TableName("result_file")
public class ResultFileEntity {
    @TableId(type = IdType.ASSIGN_ID)
    private Long id;
    private String queryId;
    private String filePath;
    private String fileFormat;
    private Long fileSize;
    private Long rowCount;
    private LocalDateTime createdAt;
}
```

```java
@Service
public class ResultFileService {
    @Autowired private ResultFileMapper resultFileMapper;

    public void recordResultFile(String queryId, String filePath, String format) {
        ResultFileEntity entity = ResultFileEntity.builder()
            .queryId(queryId)
            .filePath(filePath)
            .fileFormat(format)
            .createdAt(LocalDateTime.now())
            .build();
        resultFileMapper.insert(entity);
    }

    public List<ResultFileEntity> listByQueryId(String queryId) {
        return resultFileMapper.selectList(
            new LambdaQueryWrapper<ResultFileEntity>()
                .eq(ResultFileEntity::getQueryId, queryId)
        );
    }
}
```

### 6. 创建 MinIO 配置

```java
@Configuration
public class MinioConfig {
    @Value("${minio.endpoint}")
    private String endpoint;
    @Value("${minio.access-key}")
    private String accessKey;
    @Value("${minio.secret-key}")
    private String secretKey;

    @Bean
    public MinioClient minioClient() {
        return MinioClient.builder()
            .endpoint(endpoint)
            .credentials(accessKey, secretKey)
            .build();
    }

    @Bean
    public void initBucket() {
        // 启动时确保 bucket 存在
        boolean exists = minioClient().bucketExists(
            BucketExistsArgs.builder().bucket(bucket).build()
        );
        if (!exists) {
            minioClient().makeBucket(
                MakeBucketArgs.builder().bucket(bucket).build()
            );
        }
    }
}
```

## 验收标准

1. ✅ SQL 文件写入 MinIO 路径正确（`sql/{queryId}.sql`）
2. ✅ Preview 结果 JSON 能正确读取并返回
3. ✅ 下载链接（presigned URL）有效，可直接浏览器访问
4. ✅ 结果文件记录写入 result_file 表
5. ✅ 过期清理定时任务能正确删除 7 天前的结果
6. ✅ MinIO bucket 在应用启动时自动创建
7. ✅ 大文件读取有大小限制保护（不 OOM）
