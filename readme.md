我给你补成一个**前后端全栈工程师可落地的完整 MVP 设计方案**。依据我刚查到的官方资料：Gravitino 1.2.0 已支持管理 Paimon metadata，并作为 Paimon Catalog Proxy 支持 Filesystem/JDBC/Hive Catalog，也支持 Paimon schema/table DDL；Flink Kubernetes Operator 的核心 CR 是 `FlinkDeployment` 和 `FlinkSessionJob`；Paimon 通过 Flink 查询需要放入对应 Paimon/Flink jar，Paimon batch query 默认读最新 snapshot；Paimon system tables 可查询 snapshots/options/schema/files/partitions 等运行态元数据。([Apache Gravitino][1])

下面这版可以直接当你的项目设计文档初稿。

# Paimon Safe Query Gateway MVP 完整设计方案

## 1. 项目背景

当前团队希望基于 Apache Paimon 建设一套可控的查询入口。已有基础方向为：

* Paimon 作为实时湖仓表存储层；
* Gravitino 作为统一 Catalog / 元数据控制面；
* Flink Kubernetes Operator 作为查询任务执行控制面；
* Gateway 作为统一 API、权限、SQL 风控、查询分流、任务管理、结果管理入口；
* 前端提供元数据浏览、SQL 查询、任务状态、结果查看、策略管理等页面。

本项目不是为了替代 StarRocks、Trino、Doris、ClickHouse 这类 OLAP 引擎，而是提供一个面向 Paimon 的安全查询网关，重点解决：

1. Paimon 元数据统一管理；
2. Paimon 表结构、快照、分区、文件等信息可视化；
3. 小查询 Preview 可控执行；
4. 大查询异步任务化执行；
5. SQL 风险控制，避免全表扫描、无限制大结果、危险 DDL/DML；
6. 查询结果统一落盘和下载；
7. 查询任务可追踪、可取消、可审计；
8. 后续可接 AI Agent / 数据问答 / 指标语义层。

---

## 2. 项目定位

项目名称建议：

```text
Paimon Safe Query Gateway
```

核心定位：

```text
Gravitino 元数据控制面
+
Flink Kubernetes Operator 查询执行面
+
Gateway 安全编排面
+
前端查询与治理工作台
```

一句话定义：

```text
这是一个面向 Paimon 湖仓的元数据浏览、受控查询、异步导出和任务审计平台。
```

---

## 3. MVP 目标

MVP 版本必须实现以下核心功能：

### 3.1 元数据能力

* 查询 Gravitino Metalake；
* 查询 Catalog；
* 查询 Schema / Database；
* 查询 Table 列表；
* 查询 Table Schema；
* 查询 Table Properties；
* 查询 Paimon snapshots；
* 查询 Paimon schemas；
* 查询 Paimon options；
* 查询 Paimon partitions；
* 查询 Paimon files。

### 3.2 查询能力

* SQL Explain；
* Preview 查询；
* Export 查询；
* 查询任务状态；
* 查询取消；
* 查询结果查看；
* 查询结果下载。

### 3.3 安全能力

* 只读 SQL 控制；
* Preview 自动补 LIMIT；
* 大表强制分区过滤；
* 禁止危险 SQL；
* 查询路由判断；
* 用户查询并发限制；
* 表级查询策略；
* 查询审计。

### 3.4 运维能力

* FlinkSessionJob 自动创建；
* FlinkDeployment Application Job 自动创建；
* Kubernetes CR 状态监听；
* 查询失败原因记录；
* 查询任务自动清理；
* 结果文件管理；
* 日志查看入口。

---

## 4. MVP 不做什么

MVP 阶段明确不做：

```text
1. 不做高并发 BI 查询引擎；
2. 不支持任意复杂 SQL；
3. 不支持无限制 SELECT *；
4. 不支持大结果同步返回；
5. 不做完整数据权限系统；
6. 不做复杂血缘分析；
7. 不做 Cube 语义层；
8. 不做完整 AI 数据问答；
9. 不做自动 SQL 优化器；
10. 不承诺毫秒级查询响应。
```

这个边界必须讲清楚，否则项目会失控。

---

## 5. 总体架构

```mermaid
flowchart TD
    A[用户 / 前端 / AI Agent] --> B[Paimon Safe Query Gateway]

    B --> B1[认证与用户上下文]
    B --> B2[元数据服务]
    B --> B3[SQL 解析与风控]
    B --> B4[查询路由器]
    B --> B5[Flink Operator 编排]
    B --> B6[任务管理]
    B --> B7[结果管理]
    B --> B8[审计日志]

    B2 --> C[Apache Gravitino]
    C --> C1[Metalake]
    C --> C2[Paimon Catalog]
    C2 --> C21[Schema / Database]
    C2 --> C22[Table]
    C2 --> C23[Table Properties]

    B2 --> D[Paimon System Tables]
    D --> D1[snapshots]
    D --> D2[schemas]
    D --> D3[options]
    D --> D4[partitions]
    D --> D5[files]

    B4 --> E{查询路由}

    E -- Catalog/Schema/Table 元数据 --> C
    E -- snapshots/options/files/partitions --> F[FlinkSessionJob]
    E -- Preview 小查询 --> F
    E -- Export 大查询 --> G[FlinkDeployment Application Job]

    F --> H[Flink Session Cluster]
    G --> I[Dedicated Flink Application Cluster]

    H --> J[Paimon Catalog]
    I --> J

    J --> K[Paimon Tables]
    K --> L[HDFS / S3 / OSS / MinIO]

    F --> M[Result Writer]
    G --> M

    M --> M1[JSON 小结果]
    M --> M2[CSV 导出]
    M --> M3[Parquet 导出]
    M --> M4[Paimon 临时结果表]

    B6 --> N[MySQL/PostgreSQL]
    B7 --> N
    B8 --> N

    B2 --> O[Redis / Caffeine Cache]
```

---

## 6. 核心组件分工

### 6.1 Gravitino

Gravitino 是元数据控制面。

负责：

```text
1. Metalake 管理；
2. Paimon Catalog 注册；
3. Schema / Database 管理；
4. Table 管理；
5. Table Schema 查询；
6. Table Properties 查询；
7. Paimon Catalog 配置统一维护；
8. 后续扩展多 Catalog、权限、治理。
```

Gateway 查询这些信息时，优先走 Gravitino：

```text
Metalake
Catalog
Schema
Table
Column
Table Properties
```

### 6.2 Paimon System Tables

Paimon System Tables 负责运行态元数据。

负责查询：

```text
snapshots
schemas
options
partitions
files
manifests
tags
```

这些信息不是普通 Catalog 元数据，而是 Paimon 表的运行态状态，MVP 阶段通过 FlinkSessionJob 执行 SQL 查询。

### 6.3 Flink Kubernetes Operator

Flink Operator 是执行控制面。

负责：

```text
1. 管理 Flink Session Cluster；
2. 提交 FlinkSessionJob；
3. 创建独立 FlinkDeployment Application Job；
4. 维护 Flink Job 生命周期；
5. 查询状态回传；
6. 取消任务；
7. 任务失败状态维护。
```

### 6.4 Gateway 后端

Gateway 是业务编排面。

负责：

```text
1. 用户认证；
2. 租户上下文；
3. 元数据聚合；
4. SQL 风险分析；
5. 查询分流；
6. 创建 Kubernetes CR；
7. 查询任务管理；
8. 查询结果管理；
9. 审计日志；
10. 前端 API。
```

### 6.5 前端工作台

前端是用户操作入口。

负责：

```text
1. 元数据浏览；
2. 表详情查看；
3. SQL 编辑器；
4. SQL Explain；
5. Preview 查询；
6. Export 查询；
7. 任务列表；
8. 任务详情；
9. 结果预览；
10. 策略配置；
11. 审计查询。
```

---

## 7. 查询类型设计

### 7.1 Metadata Query

用于查询 Gravitino 管理的元数据。

示例：

```text
查询 Catalog
查询 Schema
查询 Table
查询 Table Schema
查询 Table Properties
```

路由：

```text
Frontend
  -> Gateway
  -> Gravitino
  -> Gateway
  -> Frontend
```

这类查询不走 Flink。

---

### 7.2 Runtime Metadata Query

用于查询 Paimon 表运行态信息。

示例：

```sql
SELECT *
FROM dwd_order$snapshots
ORDER BY snapshot_id DESC
LIMIT 20;

SELECT *
FROM dwd_order$options;

SELECT *
FROM dwd_order$schemas
ORDER BY schema_id DESC
LIMIT 20;

SELECT *
FROM dwd_order$partitions
LIMIT 100;

SELECT *
FROM dwd_order$files
LIMIT 100;
```

路由：

```text
Frontend
  -> Gateway
  -> FlinkSessionJob
  -> Flink Session Cluster
  -> Paimon System Tables
  -> Result Path
  -> Gateway
  -> Frontend
```

---

### 7.3 Preview Query

用于小结果集预览。

示例：

```sql
SELECT *
FROM dwd_order
WHERE dt = '2026-06-16'
LIMIT 100;
```

规则：

```text
1. 只允许 SELECT；
2. 无 LIMIT 自动补 LIMIT 100；
3. 最大 LIMIT 1000；
4. 大表必须带分区条件；
5. 默认超时 30 秒；
6. 结果写 JSON 小文件；
7. 返回前端展示。
```

路由：

```text
Gateway
  -> SQL 风控
  -> FlinkSessionJob
  -> Flink Session Cluster
  -> Paimon
  -> JSON Result
```

---

### 7.4 Light Aggregate Query

用于小范围聚合。

示例：

```sql
SELECT
    dt,
    channel,
    COUNT(*) AS cnt,
    SUM(amount) AS amount_sum
FROM dwd_order
WHERE dt BETWEEN '2026-06-01' AND '2026-06-16'
GROUP BY dt, channel
LIMIT 1000;
```

规则：

```text
1. 必须带分区过滤；
2. 时间范围受限制；
3. GROUP BY 字段数量受限制；
4. 禁止高基数字段 GROUP BY；
5. 结果行数受限制；
6. 超时受限制。
```

路由：

```text
Gateway
  -> SQL 风控
  -> FlinkSessionJob
  -> Flink Session Cluster
  -> Paimon
  -> JSON/CSV Result
```

---

### 7.5 Export Query

用于大查询和导出。

示例：

```sql
SELECT
    order_id,
    user_id,
    amount,
    dt
FROM dwd_order
WHERE dt BETWEEN '2026-06-01' AND '2026-06-16';
```

规则：

```text
1. 不同步返回数据；
2. 必须异步执行；
3. 每个任务独立 FlinkDeployment；
4. 结果写 Parquet/CSV；
5. 支持取消；
6. 支持下载；
7. 支持自动清理。
```

路由：

```text
Gateway
  -> SQL 风控
  -> FlinkDeployment Application Job
  -> Dedicated Flink Cluster
  -> Paimon
  -> MinIO/HDFS/OSS Result
```

---

## 8. 查询路由规则

```mermaid
flowchart TD
    A[请求进入 Gateway] --> B{请求类型}

    B -- Metalake/Catalog/Schema/Table --> C[Gravitino Metadata API]
    B -- snapshots/options/files/partitions --> D[FlinkSessionJob 查询系统表]
    B -- SELECT + 小范围 + LIMIT --> E[Preview Query]
    B -- SELECT + 聚合 + 小范围 --> F[Light Aggregate Query]
    B -- 大范围/无LIMIT/导出 --> G[Export Query]
    B -- 危险 SQL --> H[Reject]

    C --> I[直接返回]
    D --> J[Session Cluster]
    E --> J
    F --> J
    G --> K[Application Job]

    J --> L[小结果]
    K --> M[大结果落盘]
    H --> N[返回拒绝原因]
```

---

## 9. SQL 风控规则

### 9.1 通用规则

```text
1. 默认只允许 SELECT / SHOW / DESCRIBE；
2. 禁止 INSERT / UPDATE / DELETE / ALTER / DROP；
3. 禁止多语句 SQL；
4. 禁止访问未授权 Catalog；
5. 禁止访问未授权 Schema；
6. 禁止访问未授权 Table；
7. 禁止访问敏感系统表；
8. 禁止无条件大表扫描；
9. 禁止无限制大结果返回。
```

### 9.2 Preview 规则

```text
1. 没有 LIMIT 自动补 LIMIT 100；
2. 最大 LIMIT 为 1000；
3. 大表必须带分区条件；
4. SELECT * 查询大表时 LIMIT 最大 100；
5. JOIN 表最多 2 张；
6. GROUP BY 字段最多 5 个；
7. 禁止 GROUP BY 高基数字段，例如 order_id/user_id；
8. 默认超时 30 秒；
9. 单用户 Preview 并发最多 2 个；
10. 单表 Preview 并发最多 5 个。
```

### 9.3 Export 规则

```text
1. Export 必须异步执行；
2. 结果必须落对象存储；
3. 每个用户同时最多 2 个 Export；
4. 每个表同时最多 3 个 Export；
5. 最大运行时长默认 30 分钟；
6. 超时自动取消；
7. 结果默认保留 7 天；
8. 高风险表需要管理员授权。
```

---

## 10. 后端技术栈

推荐：

```text
Java 17
Spring Boot 3.x
Spring Security
MyBatis Plus / JPA
PostgreSQL / MySQL
Redis
Fabric8 Kubernetes Client
JSqlParser / Apache Calcite
MinIO Java SDK / Hadoop FS API
Gravitino Java Client / REST Client
OpenAPI / Swagger
```

### 10.1 后端模块结构

```text
paimon-safe-query-gateway
├── gateway-api
│   ├── controller
│   ├── dto
│   └── vo
│
├── gateway-auth
│   ├── UserContext
│   ├── TenantContext
│   ├── AuthFilter
│   └── PermissionService
│
├── gateway-metadata
│   ├── GravitinoMetadataService
│   ├── PaimonSystemMetadataService
│   ├── MetadataCacheService
│   └── MetadataAssembler
│
├── gateway-sql
│   ├── SqlParserService
│   ├── SqlRiskAnalyzer
│   ├── SqlRewriter
│   ├── SqlTableExtractor
│   └── PartitionFilterChecker
│
├── gateway-policy
│   ├── TablePolicyService
│   ├── UserQueryLimitService
│   ├── RoutePolicyService
│   └── RiskRuleService
│
├── gateway-flink
│   ├── FlinkSessionJobBuilder
│   ├── FlinkDeploymentBuilder
│   ├── FlinkK8sClientService
│   ├── FlinkStatusWatcher
│   └── FlinkCleanupService
│
├── gateway-job
│   ├── QueryJobService
│   ├── QuerySubmitService
│   ├── QueryCancelService
│   ├── QueryStatusService
│   └── QueryRetryService
│
├── gateway-result
│   ├── ResultPathService
│   ├── ResultReaderService
│   ├── ResultDownloadService
│   └── ResultCleanupService
│
├── gateway-audit
│   ├── QueryAuditService
│   └── AuditEventPublisher
│
├── gateway-common
│   ├── enums
│   ├── exception
│   ├── response
│   └── utils
│
└── query-runner
    ├── QueryRunner
    ├── GravitinoCatalogLoader
    ├── PaimonCatalogRegistrar
    ├── PreviewResultWriter
    ├── ExportResultWriter
    └── GatewayCallbackClient
```

---

## 11. QueryRunner 设计

QueryRunner 是运行在 Flink Job 里的执行器。

### 11.1 QueryRunner 职责

```text
1. 接收 query-id；
2. 读取 sql-file；
3. 连接 Gravitino 获取 Paimon Catalog 配置；
4. 初始化 Flink TableEnvironment；
5. 注册 Paimon Catalog；
6. USE CATALOG / USE DATABASE；
7. 执行 SQL；
8. Preview 结果写 JSON；
9. Export 结果写 Parquet/CSV；
10. 任务成功/失败回调 Gateway；
11. 写 error 文件；
12. 退出任务。
```

### 11.2 QueryRunner 参数

```text
--query-id
--query-type
--sql-file
--result-path
--result-format
--max-rows
--gravitino-url
--metalake
--catalog
--schema
--gateway-callback-url
```

### 11.3 SQL 文件存储

不要把 SQL 直接塞到 CR args 中。

推荐：

```text
s3://paimon-query/sql/{queryId}.sql
```

原因：

```text
1. SQL 可能很长；
2. args 转义复杂；
3. 审计不方便；
4. 任务重试不方便；
5. SQL 文件可归档。
```

---

## 12. Kubernetes 资源设计

### 12.1 Namespace

```text
paimon-gateway
```

### 12.2 常驻 Session Cluster

用于 Preview / Runtime Metadata / Light Aggregate。

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: paimon-query-session
  namespace: paimon-gateway
spec:
  image: your-registry/flink-paimon-query:1.0.0
  flinkVersion: v1_20
  mode: native
  serviceAccount: flink
  flinkConfiguration:
    execution.runtime-mode: batch
    parallelism.default: "2"
    taskmanager.numberOfTaskSlots: "2"
    table.exec.resource.default-parallelism: "2"
  jobManager:
    resource:
      memory: "2048m"
      cpu: 1
  taskManager:
    replicas: 2
    resource:
      memory: "4096m"
      cpu: 2
```

### 12.3 Preview FlinkSessionJob

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkSessionJob
metadata:
  name: preview-query-${queryId}
  namespace: paimon-gateway
  labels:
    app: paimon-query
    query-type: preview
    query-id: ${queryId}
spec:
  deploymentName: paimon-query-session
  job:
    jarURI: local:///opt/flink/usrlib/paimon-query-runner.jar
    entryClass: com.company.paimon.gateway.runner.QueryRunner
    args:
      - --query-id=${queryId}
      - --query-type=preview
      - --sql-file=s3://paimon-query/sql/${queryId}.sql
      - --result-path=s3://paimon-query/result/${queryId}/
      - --result-format=json
      - --max-rows=1000
      - --gravitino-url=http://gravitino:8090
      - --metalake=prod_lake
      - --catalog=paimon_catalog
      - --gateway-callback-url=http://paimon-gateway-api:8080/internal/query/callback
    parallelism: 2
    upgradeMode: stateless
```

### 12.4 Export FlinkDeployment

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: export-query-${queryId}
  namespace: paimon-gateway
  labels:
    app: paimon-query
    query-type: export
    query-id: ${queryId}
spec:
  image: your-registry/flink-paimon-query:1.0.0
  flinkVersion: v1_20
  mode: native
  serviceAccount: flink
  flinkConfiguration:
    execution.runtime-mode: batch
    parallelism.default: "8"
    taskmanager.numberOfTaskSlots: "2"
  jobManager:
    resource:
      memory: "4096m"
      cpu: 2
  taskManager:
    replicas: 4
    resource:
      memory: "8192m"
      cpu: 4
  job:
    jarURI: local:///opt/flink/usrlib/paimon-query-runner.jar
    entryClass: com.company.paimon.gateway.runner.QueryRunner
    args:
      - --query-id=${queryId}
      - --query-type=export
      - --sql-file=s3://paimon-query/sql/${queryId}.sql
      - --result-path=s3://paimon-query/export/${queryId}/
      - --result-format=parquet
      - --gravitino-url=http://gravitino:8090
      - --metalake=prod_lake
      - --catalog=paimon_catalog
      - --gateway-callback-url=http://paimon-gateway-api:8080/internal/query/callback
    parallelism: 8
    upgradeMode: stateless
```

---

## 13. 数据库设计

### 13.1 query_job

```sql
CREATE TABLE query_job (
    id BIGINT PRIMARY KEY,
    query_id VARCHAR(128) NOT NULL UNIQUE,
    user_id VARCHAR(128) NOT NULL,
    tenant_id VARCHAR(128),
    metalake VARCHAR(128) NOT NULL,
    catalog_name VARCHAR(128) NOT NULL,
    schema_name VARCHAR(128),
    query_type VARCHAR(32) NOT NULL,
    route_type VARCHAR(64) NOT NULL,
    raw_sql TEXT NOT NULL,
    rewrite_sql TEXT,
    status VARCHAR(32) NOT NULL,
    risk_level VARCHAR(32),
    k8s_namespace VARCHAR(128),
    flink_deployment_name VARCHAR(256),
    flink_session_job_name VARCHAR(256),
    flink_job_id VARCHAR(256),
    sql_file_path VARCHAR(1024),
    result_path VARCHAR(1024),
    result_format VARCHAR(32),
    error_message TEXT,
    submit_time TIMESTAMP,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
);
```

### 13.2 query_table_policy

```sql
CREATE TABLE query_table_policy (
    id BIGINT PRIMARY KEY,
    metalake VARCHAR(128) NOT NULL,
    catalog_name VARCHAR(128) NOT NULL,
    schema_name VARCHAR(128) NOT NULL,
    table_name VARCHAR(128) NOT NULL,
    table_level VARCHAR(32) NOT NULL,
    partition_keys VARCHAR(512),
    preview_enabled BOOLEAN NOT NULL,
    export_enabled BOOLEAN NOT NULL,
    require_partition_filter BOOLEAN NOT NULL,
    preview_max_limit INT NOT NULL,
    preview_timeout_seconds INT NOT NULL,
    export_timeout_minutes INT NOT NULL,
    max_scan_partitions INT,
    max_group_by_keys INT,
    max_join_tables INT,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
);
```

### 13.3 query_audit

```sql
CREATE TABLE query_audit (
    id BIGINT PRIMARY KEY,
    query_id VARCHAR(128),
    user_id VARCHAR(128) NOT NULL,
    tenant_id VARCHAR(128),
    action VARCHAR(64) NOT NULL,
    metalake VARCHAR(128),
    catalog_name VARCHAR(128),
    schema_name VARCHAR(128),
    table_name VARCHAR(128),
    sql_digest VARCHAR(128),
    client_ip VARCHAR(64),
    status VARCHAR(32),
    message TEXT,
    created_at TIMESTAMP NOT NULL
);
```

### 13.4 result_file

```sql
CREATE TABLE result_file (
    id BIGINT PRIMARY KEY,
    query_id VARCHAR(128) NOT NULL,
    file_path VARCHAR(1024) NOT NULL,
    file_format VARCHAR(32) NOT NULL,
    file_size BIGINT,
    row_count BIGINT,
    created_at TIMESTAMP NOT NULL
);
```

### 13.5 query_limit_counter

```sql
CREATE TABLE query_limit_counter (
    id BIGINT PRIMARY KEY,
    user_id VARCHAR(128) NOT NULL,
    table_key VARCHAR(512),
    running_preview_count INT NOT NULL,
    running_export_count INT NOT NULL,
    updated_at TIMESTAMP NOT NULL
);
```

---

## 14. 后端 API 设计

### 14.1 认证

```http
POST /api/auth/login
GET  /api/auth/me
POST /api/auth/logout
```

### 14.2 元数据 API

```http
GET /api/metadata/metalakes
GET /api/metadata/catalogs
GET /api/metadata/catalogs/{catalog}/schemas
GET /api/metadata/catalogs/{catalog}/schemas/{schema}/tables
GET /api/metadata/catalogs/{catalog}/schemas/{schema}/tables/{table}
```

### 14.3 Paimon 运行态元数据 API

```http
GET /api/paimon/{catalog}/{schema}/{table}/snapshots
GET /api/paimon/{catalog}/{schema}/{table}/schemas
GET /api/paimon/{catalog}/{schema}/{table}/options
GET /api/paimon/{catalog}/{schema}/{table}/partitions
GET /api/paimon/{catalog}/{schema}/{table}/files
```

### 14.4 查询 API

```http
POST /api/query/explain
POST /api/query/preview
POST /api/query/export
GET  /api/query/jobs
GET  /api/query/jobs/{queryId}
POST /api/query/jobs/{queryId}/cancel
GET  /api/query/jobs/{queryId}/result
GET  /api/query/jobs/{queryId}/download
```

### 14.5 策略 API

```http
GET  /api/policies/table
POST /api/policies/table
PUT  /api/policies/table/{id}
DELETE /api/policies/table/{id}
```

### 14.6 审计 API

```http
GET /api/audit/queries
GET /api/audit/queries/{queryId}
```

### 14.7 内部回调 API

```http
POST /internal/query/callback
```

---

## 15. 前端技术栈

推荐：

```text
Vue 3
Vite
TypeScript
Element Plus
Pinia
Vue Router
Axios
Monaco Editor
ECharts
Day.js
FileSaver
```

如果你团队偏 React，也可以用：

```text
React
Vite
TypeScript
Ant Design
Zustand
React Router
Monaco Editor
ECharts
```

这里按 Vue 3 设计。

---

## 16. 前端页面设计

### 16.1 登录页

路径：

```text
/login
```

功能：

```text
1. 用户名密码登录；
2. Token 存储；
3. 登录后进入工作台。
```

---

### 16.2 首页 Dashboard

路径：

```text
/dashboard
```

展示：

```text
1. 今日查询次数；
2. 当前运行任务；
3. 失败任务数；
4. Export 任务数；
5. Preview 任务数；
6. 最近查询记录；
7. 查询失败趋势；
8. 资源使用概览。
```

---

### 16.3 元数据浏览页

路径：

```text
/metadata
```

布局：

```text
左侧：Metalake / Catalog / Schema / Table 树
右侧：表详情
```

表详情 Tab：

```text
1. Columns；
2. Properties；
3. Snapshots；
4. Schemas；
5. Options；
6. Partitions；
7. Files；
8. Sample Preview。
```

---

### 16.4 SQL 工作台

路径：

```text
/query/editor
```

功能：

```text
1. Catalog 选择；
2. Schema 选择；
3. Monaco SQL 编辑器；
4. 表字段提示；
5. Explain 按钮；
6. Preview 按钮；
7. Export 按钮；
8. 查询结果表格；
9. 错误信息展示；
10. 查询历史。
```

按钮逻辑：

```text
Explain：只分析，不执行；
Preview：执行小查询；
Export：提交异步导出；
Format：格式化 SQL；
Clear：清空编辑器。
```

---

### 16.5 查询任务页

路径：

```text
/query/jobs
```

列表字段：

```text
Query ID
用户
Catalog
Schema
查询类型
路由类型
状态
风险等级
开始时间
结束时间
耗时
操作
```

操作：

```text
查看详情
取消任务
查看结果
下载结果
查看日志
```

---

### 16.6 查询任务详情页

路径：

```text
/query/jobs/:queryId
```

展示：

```text
1. 基本信息；
2. 原始 SQL；
3. 改写后 SQL；
4. 风险分析结果；
5. FlinkDeployment / FlinkSessionJob 名称；
6. Flink Job ID；
7. K8s 状态；
8. 结果文件；
9. 错误日志；
10. 审计记录。
```

---

### 16.7 表策略配置页

路径：

```text
/policies/table
```

功能：

```text
1. 表级别配置；
2. 分区字段配置；
3. Preview 是否开启；
4. Export 是否开启；
5. 是否强制分区过滤；
6. Preview 最大 LIMIT；
7. Preview 超时时间；
8. Export 超时时间；
9. 最大 JOIN 表数量；
10. 最大 GROUP BY 字段数量。
```

---

### 16.8 审计日志页

路径：

```text
/audit
```

展示：

```text
用户
动作
SQL 摘要
Catalog
Schema
Table
IP
状态
时间
```

支持筛选：

```text
用户
时间范围
表名
状态
查询类型
```

---

## 17. 前端路由设计

```text
/login
/dashboard
/metadata
/query/editor
/query/jobs
/query/jobs/:queryId
/policies/table
/audit
/system/users
/system/settings
```

---

## 18. 前端组件设计

```text
components/
├── MetadataTree.vue
├── TableSchemaPanel.vue
├── TableSnapshotPanel.vue
├── TableOptionsPanel.vue
├── TableFilesPanel.vue
├── SqlEditor.vue
├── SqlExplainPanel.vue
├── QueryResultTable.vue
├── QueryJobStatusTag.vue
├── QueryJobDetailDrawer.vue
├── ResultFileList.vue
├── TablePolicyForm.vue
└── AuditLogTable.vue
```

---

## 19. 前端状态管理

Pinia Store：

```text
stores/
├── authStore.ts
├── metadataStore.ts
├── queryStore.ts
├── jobStore.ts
├── policyStore.ts
└── auditStore.ts
```

---

## 20. 查询交互流程

### 20.1 Preview 查询流程

```mermaid
sequenceDiagram
    participant U as User
    participant FE as Frontend
    participant GW as Gateway
    participant K8S as Kubernetes API
    participant OP as Flink Operator
    participant F as Flink Session Cluster
    participant P as Paimon
    participant S as Object Storage

    U->>FE: 点击 Preview
    FE->>GW: POST /api/query/preview
    GW->>GW: SQL 风控
    GW->>GW: 自动补 LIMIT
    GW->>S: 写 SQL 文件
    GW->>K8S: 创建 FlinkSessionJob
    K8S->>OP: Watch CR
    OP->>F: 提交 Job
    F->>P: 查询 Paimon
    F->>S: 写 JSON 结果
    F->>GW: 回调完成
    FE->>GW: 轮询 QueryJob
    GW->>FE: 返回结果
```

### 20.2 Export 查询流程

```mermaid
sequenceDiagram
    participant U as User
    participant FE as Frontend
    participant GW as Gateway
    participant K8S as Kubernetes API
    participant OP as Flink Operator
    participant F as Dedicated Flink Cluster
    participant P as Paimon
    participant S as Object Storage

    U->>FE: 点击 Export
    FE->>GW: POST /api/query/export
    GW->>GW: SQL 风控
    GW->>S: 写 SQL 文件
    GW->>K8S: 创建 FlinkDeployment
    K8S->>OP: Watch CR
    OP->>F: 拉起独立 Flink Cluster
    F->>P: 查询 Paimon
    F->>S: 写 Parquet/CSV
    F->>GW: 回调完成
    FE->>GW: 轮询任务状态
    GW->>FE: 返回下载路径
```

---

## 21. 元数据缓存策略

| 元数据              | 来源                  | 缓存         |
| ---------------- | ------------------- | ---------- |
| Metalake         | Gravitino           | 5 分钟       |
| Catalog          | Gravitino           | 5 分钟       |
| Schema           | Gravitino           | 5 分钟       |
| Table List       | Gravitino           | 1-5 分钟     |
| Table Schema     | Gravitino           | 5-30 分钟    |
| Table Properties | Gravitino           | 5-30 分钟    |
| Snapshots        | Paimon System Table | 30-60 秒    |
| Options          | Paimon System Table | 5 分钟       |
| Partitions       | Paimon System Table | 1-5 分钟     |
| Files            | Paimon System Table | 分页查询，不全量缓存 |

---

## 22. 查询状态流转

```text
CREATED
  -> ANALYZING
  -> REJECTED
  -> SUBMITTED
  -> RUNNING
  -> FINISHED
  -> FAILED
  -> CANCELLED
  -> TIMEOUT
  -> CLEANED
```

状态说明：

```text
CREATED：任务记录已创建；
ANALYZING：正在做 SQL 风控；
REJECTED：SQL 被规则拒绝；
SUBMITTED：已创建 K8s CR；
RUNNING：Flink Job 正在执行；
FINISHED：任务完成；
FAILED：任务失败；
CANCELLED：用户取消；
TIMEOUT：超时取消；
CLEANED：CR / 临时文件已清理。
```

---

## 23. 部署架构

```text
Kubernetes Namespace: paimon-gateway

组件：
1. gravitino-server
2. paimon-gateway-api
3. paimon-gateway-web
4. flink-kubernetes-operator
5. paimon-query-session FlinkDeployment
6. mysql/postgresql
7. redis
8. minio 或 hdfs
```

---

## 24. 镜像设计

### 24.1 Gateway API 镜像

```text
your-registry/paimon-gateway-api:1.0.0
```

包含：

```text
Spring Boot 后端服务
Gravitino Client
Kubernetes Client
SQL Parser
Object Storage SDK
```

### 24.2 Gateway Web 镜像

```text
your-registry/paimon-gateway-web:1.0.0
```

包含：

```text
Vue 前端静态资源
Nginx
```

### 24.3 Flink Query 镜像

```text
your-registry/flink-paimon-query:1.0.0
```

包含：

```text
Flink Runtime
Paimon Flink Connector
Hadoop/S3/OSS Connector
Gravitino Client
paimon-query-runner.jar
日志配置
```

---

## 25. 开发里程碑

### 第 1 周：基础设施跑通

目标：

```text
1. 部署 Gravitino；
2. 创建 Paimon Catalog；
3. 部署 Flink Kubernetes Operator；
4. 构建 Flink Query 镜像；
5. 手工创建 Flink Session Cluster；
6. 手工提交 FlinkSessionJob 查询 Paimon。
```

验收：

```text
FlinkSessionJob 能查询 Paimon 表并输出 JSON 结果。
```

---

### 第 2 周：后端 MVP

目标：

```text
1. Metadata API；
2. Query Explain API；
3. Preview API；
4. Job 状态 API；
5. Kubernetes CR 创建；
6. SQL 文件写对象存储；
7. 查询结果读取。
```

验收：

```text
前端或 Postman 能提交 Preview 查询，并看到结果。
```

---

### 第 3 周：前端 MVP

目标：

```text
1. 登录页；
2. 元数据浏览页；
3. SQL 工作台；
4. 查询任务列表；
5. 查询结果展示。
```

验收：

```text
用户能在页面选择表、写 SQL、Explain、Preview、查看结果。
```

---

### 第 4 周：Export + 策略 + 审计

目标：

```text
1. Export 查询；
2. 独立 FlinkDeployment；
3. 结果下载；
4. 表策略配置；
5. 查询审计；
6. 任务取消；
7. 任务清理。
```

验收：

```text
用户能提交大查询导出，任务完成后下载结果。
```

---

## 26. MVP 验收标准

| 模块            | 验收标准                                   |
| ------------- | -------------------------------------- |
| Gravitino     | 能创建并查询 Paimon Catalog / Schema / Table |
| Metadata      | 前端能浏览 Catalog、库、表、字段                   |
| System Tables | 能查询 snapshots/options/partitions/files |
| Preview       | 小查询能通过 FlinkSessionJob 返回结果            |
| Export        | 大查询能通过 FlinkDeployment 导出文件            |
| SQL Explain   | 能判断 Preview/Export/Reject              |
| SQL 风控        | 无 LIMIT 自动补，危险 SQL 拒绝                  |
| Job 管理        | 能查看状态、取消任务                             |
| Result        | 能预览 JSON 小结果，下载导出文件                    |
| Policy        | 能配置表级策略                                |
| Audit         | 能记录用户、SQL、状态、结果路径                      |
| Cleanup       | 任务结束后能清理 CR 和过期文件                      |

---

## 27. 风险点

### 27.1 FlinkSessionJob 不适合高并发

解决：

```text
1. Preview 并发限制；
2. Session Cluster 只跑小查询；
3. 大查询走独立 Application Job；
4. 必须做任务队列。
```

### 27.2 Paimon 表小文件太多导致查询慢

解决：

```text
1. 加 compact 任务；
2. 加 snapshot expire；
3. 加文件数监控；
4. files 系统表分页查询；
5. 高风险表禁止 Preview。
```

### 27.3 SQL 风控不准确

解决：

```text
1. MVP 先做硬规则；
2. 只允许简单 SELECT；
3. 大表必须配置 partition_keys；
4. 风险不确定时转 Export 或拒绝。
```

### 27.4 Gravitino 与 Flink Catalog 配置不一致

解决：

```text
1. Flink QueryRunner 必须从 Gravitino 拉取 Catalog Properties；
2. 不允许 QueryRunner 硬编码 warehouse；
3. Catalog 变更后清理缓存；
4. 前端显示当前 Catalog 配置。
```

### 27.5 查询结果过大

解决：

```text
1. Preview 最大 LIMIT；
2. Export 结果落盘；
3. 结果文件大小限制；
4. 结果保留时间；
5. 下载权限校验。
```

---

## 28. 最终落地版本说明

MVP 最终形态：

```text
前端：
  Vue3 + Element Plus + Monaco Editor

后端：
  Spring Boot + Gravitino Client + Kubernetes Client + SQL Parser

元数据：
  Gravitino + Paimon System Tables

执行：
  Flink Kubernetes Operator
  - FlinkSessionJob 跑 Preview
  - FlinkDeployment 跑 Export

存储：
  Paimon + HDFS/S3/OSS
  MinIO/HDFS 保存查询结果

数据库：
  MySQL/PostgreSQL 保存任务、策略、审计

缓存：
  Redis/Caffeine 缓存元数据
```

一句话总结：

```text
这个 MVP 的核心不是“让用户随便查 Paimon”，而是“让用户通过 Gravitino 管理和发现 Paimon 表，再通过 Flink Kubernetes Operator 以受控任务方式查询 Paimon”。
```

## 我再给你一个更直接的落地建议

你是前后端全栈工程师，所以第一版别贪。**先做 4 个页面 + 6 个后端能力** 就能跑出 MVP：

**4 个页面：**

1. 元数据浏览页；
2. SQL 工作台；
3. 查询任务页；
4. 表策略页。

**6 个后端能力：**

1. Gravitino 元数据 API；
2. SQL Explain；
3. Preview 提交 FlinkSessionJob；
4. Export 提交 FlinkDeployment；
5. Job 状态/取消/结果；
6. Audit + Policy。

最先写的不是前端，也不是复杂 SQL 解析，而是这个闭环：

```text
Gravitino 查到表
  ↓
前端选表写 SQL
  ↓
Gateway 自动补 LIMIT
  ↓
创建 FlinkSessionJob
  ↓
QueryRunner 查 Paimon
  ↓
结果写 MinIO
  ↓
前端展示结果
```

这个闭环打通，你的项目就站住了。

[1]: https://gravitino.apache.org/docs/1.2.0/lakehouse-paimon-catalog?utm_source=chatgpt.com "Paimon catalog | Apache Gravitino"

# paimon-gateway
