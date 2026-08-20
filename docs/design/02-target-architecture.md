# 目标架构与数据流

## 架构原则

- Gateway 是唯一对用户开放的控制面，服务端从已验证 JWT 生成 `tenantId/requesterId`；请求体和自定义 Header 不能覆盖可信身份。
- 浏览器只访问 `/api/**`。Nginx 对 `/internal/**` 固定返回 404；Runner 通过集群网络直接访问 Gateway 内部接口。
- Gateway 决定允许执行的 SQL、策略快照、结果路径和 Flink 资源名；Runner 只消费一次任务描述并执行。
- Preview 与运行态元数据提交 `FlinkSessionJob` 到既有 Session 集群；Export 创建独立 `FlinkDeployment` Application Job。
- Gateway 与 Flink Pod 将同一 RWX PVC 挂载到 `/results`，结果 URI 根固定为 `file:///results/`。
- PostgreSQL 是任务、状态机、dispatch/outbox、策略、审计、结果和恢复租约的持久化事实源。

## 组件和信任边界

```mermaid
flowchart LR
    subgraph U["不可信用户边界"]
      B["Browser"]
    end
    subgraph E["Edge 边界"]
      W["Vue + unprivileged Nginx :8080"]
    end
    subgraph C["Gateway 控制面"]
      G["Spring Boot Gateway :8080"]
      DB[("PostgreSQL :5432")]
      M["Gravitino :8090"]
    end
    subgraph K["Kubernetes / Flink 运行边界"]
      OP["Flink Kubernetes Operator"]
      S["Flink SessionDeployment"]
      R["QueryRunner\nSessionJob / Application Job"]
      API["Kubernetes API :443"]
    end
    subgraph D["共享数据边界"]
      P[("Paimon tables")]
      V[("RWX PVC mounted /results")]
    end

    B -->|"HTTPS /api + Bearer JWT"| W
    W -->|"proxy /api only"| G
    W -. "404 /internal" .-> G
    G -->|"JDBC + Flyway V1-V11"| DB
    G -->|"metadata/catalog properties"| M
    G -->|"create/read/delete Flink CR\nleast-privilege ServiceAccount"| API
    API --> OP
    OP --> S
    OP --> R
    R -->|"read catalog properties"| M
    R -->|"Flink SQL"| P
    R -->|"write data.json/csv/parquet"| V
    G -->|"validate and stream signed result"| V
    R -->|"internal callback + scoped expiring Job Token"| G
```

`Job Token` 绑定 `queryId + attempt`，默认 24 小时、最大配置 7 天。Token 会出现在 Flink CR 参数中，因此读取这些 CR 的权限属于敏感权限；仓库 Role 不授予 Secret read 或通配权限，但 Operator 和集群管理员仍能看到 Token。

## 查询数据流

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant Web
    participant Gateway
    participant PG as PostgreSQL
    participant K8s as Kubernetes API / Operator
    participant Runner
    participant Grav as Gravitino
    participant Paimon
    participant RWX as RWX /results

    User->>Web: 登录并提交 SQL
    Web->>Gateway: POST /api/queries + Bearer JWT + Idempotency-Key
    Gateway->>Gateway: 解析单条 SQL、应用策略、Preview LIMIT <= 1000
    Gateway->>PG: 原子保存任务、策略快照、审计和 dispatch outbox
    Gateway->>K8s: 创建 FlinkSessionJob 或 FlinkDeployment
    Gateway-->>Web: 202 {queryId}
    Runner->>Gateway: RUNNING callback + Job Token
    Runner->>Gateway: GET runtime-descriptor + X-Job-Token
    Runner->>Grav: 读取 Paimon Catalog properties
    Runner->>Paimon: 执行服务端批准的 SQL
    Runner->>RWX: 原子发布结果文件
    Runner->>Gateway: FINISHED/FAILED + result metadata + Job Token
    Gateway->>PG: 幂等状态转换、结果元数据、审计
    Web->>Gateway: GET status/download
    Gateway-->>Web: 短时签名下载 URL
    Web->>Gateway: GET /api/query-results/download?token=...
    Gateway->>RWX: 校验路径、存在性、过期和撤销
    Gateway-->>Web: 文件流
```

事件以 `(queryId, attempt, eventId)` 幂等。终态为 `REJECTED | FINISHED | FAILED | CANCELLED | TIMEOUT | CLEANED`，不能回退。若终态 callback 到达时缺少 `RUNNING`，Gateway 会在同一事务和行锁内补齐合法状态转换。

## 元数据流

普通 Catalog/Schema/Table 元数据由 Gateway 调用 Gravitino，然后按当前租户策略过滤；没有有效表策略时返回空集合。运行态元数据只接受固定 kind：`snapshots`、`schemas`、`options`、`partitions`、`files`，客户端不能传任意系统表后缀或 SQL。

运行态请求缓存命中返回 200 `READY`；未命中时创建服务端 `RUNTIME_METADATA` Session Job 并返回 202 `PENDING`。`files` 最多 100 行且不缓存；其他 kind 最多 1,000 行，TTL 分别是 45 秒、5 分钟、5 分钟、3 分钟。

## 取消、恢复与清理

取消先在 PostgreSQL 原子写入 `CANCELLED`、转换事件和 `CANCEL_PENDING`，再删除 Flink CR、撤销结果并清理文件。外部清理失败会留下可重试状态，callback 和状态恢复不能覆盖已提交的取消终态。

Gateway 启动和定时任务会恢复 dispatch/cancellation outbox，并以 V11 的 `reconcile_after`/lease 有界认领 `SUBMITTED|RUNNING` 作业。恢复使用 `FOR UPDATE SKIP LOCKED`、延期轮转和进程内单飞；真实 PostgreSQL 多副本行为尚未验证，属于 `external_blocked`。

## 部署拓扑限制

Kustomize base 包含 2 副本 Gateway、Web、单实例 PostgreSQL、使用嵌入式 H2 元数据的 Gravitino、Flink Session 集群、RBAC、default-deny NetworkPolicy、Ingress/TLS 引用和 RWX PVC。PostgreSQL 与 Gravitino 只是非生产基线，环境 overlay 必须替换镜像名、域名、StorageClass，并通过外部 Secret 管理器提供敏感值。详见 [部署手册](../DEPLOYMENT.md)。
