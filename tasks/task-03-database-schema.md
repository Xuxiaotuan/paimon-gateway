# Task 03：数据库表结构设计与创建（5张核心表）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 03 |
| 阶段 | 基础设施（第 1 层） |
| 依赖 | Task 01（后端工程结构） |
| 对应设计章节 | 第 13 节（数据库设计） |
| 预估耗时 | 3-4 小时 |

## 目标

设计并创建 5 张核心数据库表，编写 DDL 脚本和对应的 MyBatis Plus Entity 类、Mapper 接口。

## 执行步骤

### 1. 创建 DDL 脚本目录

```
paimon-safe-query-gateway/
└── docs/
    └── sql/
        ├── init-postgresql.sql    ← PostgreSQL 版本（主推）
        └── init-mysql.sql         ← MySQL 版本（备选）
```

### 2. 编写 PostgreSQL DDL（init-postgresql.sql）

```sql
-- ==========================================
-- 1. query_job 查询任务主表
-- ==========================================
CREATE TABLE query_job (
    id                      BIGSERIAL PRIMARY KEY,
    query_id                VARCHAR(128) NOT NULL UNIQUE,
    user_id                 VARCHAR(128) NOT NULL,
    tenant_id               VARCHAR(128),
    metalake                VARCHAR(128) NOT NULL,
    catalog_name            VARCHAR(128) NOT NULL,
    schema_name             VARCHAR(128),
    query_type              VARCHAR(32) NOT NULL,           -- PREVIEW / EXPORT / RUNTIME_METADATA
    route_type              VARCHAR(64) NOT NULL,           -- GRAVITINO / SESSION_JOB / APPLICATION_JOB
    raw_sql                 TEXT NOT NULL,                   -- 用户原始 SQL
    rewrite_sql             TEXT,                            -- 改写后的 SQL
    status                  VARCHAR(32) NOT NULL DEFAULT 'CREATED',  -- 状态机见第 22 节
    risk_level              VARCHAR(32),                    -- LOW / MEDIUM / HIGH / REJECTED
    k8s_namespace           VARCHAR(128),
    flink_deployment_name   VARCHAR(256),                   -- FlinkDeployment CR 名
    flink_session_job_name  VARCHAR(256),                   -- FlinkSessionJob CR 名
    flink_job_id            VARCHAR(256),                   -- Flink 内部 Job ID
    sql_file_path           VARCHAR(1024),                  -- SQL 文件存放路径 (S3/MinIO)
    result_path             VARCHAR(1024),                  -- 结果文件目录
    result_format           VARCHAR(32),                    -- JSON / CSV / PARQUET
    error_message           TEXT,                            -- 失败原因
    submit_time             TIMESTAMP,                      -- 提交 K8s 时间
    start_time              TIMESTAMP,                      -- Flink 开始执行时间
    end_time                TIMESTAMP,                      -- 结束时间
    created_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 索引
CREATE INDEX idx_query_job_user_id ON query_job(user_id);
CREATE INDEX idx_query_job_status ON query_job(status);
CREATE INDEX idx_query_job_created_at ON query_job(created_at);
CREATE INDEX idx_query_job_catalog_schema ON query_job(catalog_name, schema_name);

-- ==========================================
-- 2. query_table_policy 表级策略表
-- ==========================================
CREATE TABLE query_table_policy (
    id                      BIGSERIAL PRIMARY KEY,
    metalake                VARCHAR(128) NOT NULL,
    catalog_name            VARCHAR(128) NOT NULL,
    schema_name             VARCHAR(128) NOT NULL,
    table_name              VARCHAR(128) NOT NULL,
    table_level             VARCHAR(32) NOT NULL DEFAULT 'NORMAL',  -- NORMAL / HIGH_RISK / BLOCKED
    partition_keys          VARCHAR(512),                   -- 分区字段，逗号分隔，如 "dt,channel"
    preview_enabled         BOOLEAN NOT NULL DEFAULT TRUE,
    export_enabled          BOOLEAN NOT NULL DEFAULT TRUE,
    require_partition_filter BOOLEAN NOT NULL DEFAULT FALSE,
    preview_max_limit       INT NOT NULL DEFAULT 100,
    preview_timeout_seconds INT NOT NULL DEFAULT 30,
    export_timeout_minutes  INT NOT NULL DEFAULT 30,
    max_scan_partitions     INT,                            -- 最大扫描分区数
    max_group_by_keys       INT DEFAULT 5,
    max_join_tables         INT DEFAULT 2,
    created_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(metalake, catalog_name, schema_name, table_name)
);

-- ==========================================
-- 3. query_audit 审计日志表
-- ==========================================
CREATE TABLE query_audit (
    id                      BIGSERIAL PRIMARY KEY,
    query_id                VARCHAR(128),                   -- 关联 query_job.query_id，可能为空（如纯元数据查询）
    user_id                 VARCHAR(128) NOT NULL,
    tenant_id               VARCHAR(128),
    action                  VARCHAR(64) NOT NULL,           -- QUERY_SUBMIT / QUERY_CANCEL / QUERY_FINISH / METADATA_VIEW ...
    metalake                VARCHAR(128),
    catalog_name            VARCHAR(128),
    schema_name             VARCHAR(128),
    table_name              VARCHAR(128),
    sql_digest              VARCHAR(128),                   -- SQL 摘要（脱敏后）
    client_ip               VARCHAR(64),
    status                  VARCHAR(32),                    -- SUCCESS / FAILURE
    message                 TEXT,                            -- 额外信息
    created_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_query_audit_user_id ON query_audit(user_id);
CREATE INDEX idx_query_audit_created_at ON query_audit(created_at);
CREATE INDEX idx_query_audit_query_id ON query_audit(query_id);
CREATE INDEX idx_query_audit_table ON query_audit(catalog_name, schema_name, table_name);

-- ==========================================
-- 4. result_file 结果文件表
-- ==========================================
CREATE TABLE result_file (
    id                      BIGSERIAL PRIMARY KEY,
    query_id                VARCHAR(128) NOT NULL,
    file_path               VARCHAR(1024) NOT NULL,         -- S3/MinIO 完整路径
    file_format             VARCHAR(32) NOT NULL,           -- JSON / CSV / PARQUET
    file_size               BIGINT,                         -- 字节
    row_count               BIGINT,                         -- 行数
    created_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_result_file_query_id ON result_file(query_id);

-- ==========================================
-- 5. query_limit_counter 并发计数表
-- ==========================================
CREATE TABLE query_limit_counter (
    id                      BIGSERIAL PRIMARY KEY,
    user_id                 VARCHAR(128) NOT NULL,
    table_key               VARCHAR(512),                   -- "metalake.catalog.schema.table"，可为空（用户级计数）
    running_preview_count   INT NOT NULL DEFAULT 0,
    running_export_count    INT NOT NULL DEFAULT 0,
    updated_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(user_id, table_key)
);
```

### 3. 编写 MySQL DDL（init-mysql.sql）

差异点：
- `BIGSERIAL` → `BIGINT AUTO_INCREMENT`
- `BOOLEAN` → `TINYINT(1)`
- `TIMESTAMP` 默认值保持一致
- 字符集：`DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`

### 4. 创建 MyBatis Plus Entity 类

每个表一个 Entity，放在对应模块的 `entity/` 包下：

#### `gateway-job/.../entity/QueryJobEntity.java`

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
    private String queryType;
    private String routeType;
    private String rawSql;
    private String rewriteSql;
    private String status;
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

其余 4 个 Entity 同理（`TablePolicyEntity`、`QueryAuditEntity`、`ResultFileEntity`、`QueryLimitCounterEntity`）。

### 5. 创建 Mapper 接口

每个 Entity 对应一个 Mapper：

```java
@Mapper
public interface QueryJobMapper extends BaseMapper<QueryJobEntity> {
}
```

### 6. 创建 Mapper XML（如需要自定义查询）

`gateway-job/src/main/resources/mapper/QueryJobMapper.xml` 中可预留复杂查询的 SQL 映射。

## 验收标准

1. ✅ DDL 脚本存在于 `docs/sql/` 目录
2. ✅ PostgreSQL 版本可直接在 psql 中执行无报错
3. ✅ MySQL 版本可直接在 mysql 中执行无报错
4. ✅ 5 个 Entity 类存在，字段与 DDL 一一对应
5. ✅ 5 个 Mapper 接口存在，继承 `BaseMapper`
6. ✅ 唯一约束、索引与 DDL 一致
