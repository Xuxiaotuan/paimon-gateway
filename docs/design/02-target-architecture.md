# 目标架构与数据流

## 架构原则

- Gateway 是唯一对用户开放的控制面，服务端从已验证 JWT 生成 `tenantId/requesterId`；请求体和自定义 Header 不能覆盖可信身份。
- 浏览器只访问 `/api/**`。Nginx 对 `/internal/**` 固定返回 404；Runner 通过集群网络直接访问 Gateway 内部接口。
- Gateway 决定允许执行的 SQL、策略快照、持久化 `execution_backend` 和结果路径；执行端不能自行切换后端。
- Preview 可按配置走单节点 Pekko Query Server；Export 与运行态元数据仍走 Flink。新 PREVIEW 的路由开关与历史 PEKKO attempt 的处理能力解耦，回滚必须先切新流量、排空后再禁用 Pekko。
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
    subgraph Q["Pekko PREVIEW 运行边界"]
      PQS["Pekko Query Server :8091\nCalcite + Paimon + Pekko Streams"]
    end
    subgraph D["共享数据边界"]
      P[("Paimon tables")]
      V[("RWX PVC mounted /results")]
    end

    B -->|"HTTPS /api + Bearer JWT"| W
    W -->|"proxy /api only"| G
    W -. "404 /internal" .-> G
    G -->|"JDBC + Flyway V1-V13"| DB
    G -->|"metadata/catalog properties"| M
    G -->|"create/read/delete Flink CR\nleast-privilege ServiceAccount"| API
    G -->|"PREVIEW v1 + Bearer service token"| PQS
    API --> OP
    OP --> S
    OP --> R
    R -->|"read catalog properties"| M
    R -->|"Flink SQL"| P
    PQS -->|"Paimon Catalog/TableScan/TableRead"| P
    PQS -->|"bounded JSON stream"| G
    R -->|"Flink result writer"| V
    G -->|"Pekko complete stream only\natomic data.json publication"| V
    G -->|"validate and stream signed result"| V
    R -->|"internal callback + scoped expiring Job Token"| G
```

`Job Token` 绑定 `queryId + attempt`，默认 24 小时、最大配置 7 天。Token 会出现在 Flink CR 参数中，因此读取这些 CR 的权限属于敏感权限；仓库 Role 不授予 Secret read 或通配权限，但 Operator 和集群管理员仍能看到 Token。

Pekko Query Server 只读 warehouse，不挂载结果目录；Gateway 是 Pekko 结果的唯一发布者。Compose 的 `query-results` 命名卷只挂 Gateway。Kubernetes 中 Flink 仍是受信任的独立结果写者，但 Pekko Pod 使用不同 UID 10003，且不得挂 `/results`。Gateway 结果根必须由专用 UID 10001 管理，并禁止不受信进程以同 UID 进入该挂载。

## 查询数据流

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant Web
    participant Gateway
    participant PG as PostgreSQL
    participant PQS as Pekko Query Server
    participant K8s as Kubernetes API / Operator
    participant Runner as Flink QueryRunner
    participant Grav as Gravitino
    participant Paimon
    participant RWX as RWX /results

    User->>Web: 登录并提交 SQL
    Web->>Gateway: POST /api/queries + Bearer JWT + Idempotency-Key
    Gateway->>Gateway: 解析单条 SQL、应用策略、Preview LIMIT <= 1000
    Gateway->>PG: 原子保存任务、策略快照、审计和 dispatch outbox
    Gateway->>PG: 保存 execution_backend=PEKKO 或 FLINK
    Gateway-->>Web: 202 {queryId}
    alt PREVIEW 且 preview-backend=pekko 且 pekko.enabled=true
      Gateway->>PQS: 内部 v1 HTTP；Bearer service token
      PQS->>Paimon: 固定快照、Paimon split、背压读取
      Paimon-->>PQS: 真实 Paimon row stream
      PQS-->>Gateway: 流式 columns/types/rows/truncated
      Gateway->>RWX: 完整接收临时文件后原子发布 data.json
      Gateway->>PG: FINISHED/FAILED/CANCELLED + 结果元数据 + 审计
    else EXPORT、运行态元数据或回滚后的 PREVIEW
      Gateway->>K8s: 创建 FlinkSessionJob 或 FlinkDeployment
      K8s-->>Runner: 启动 Flink Job
      Runner->>Gateway: RUNNING callback + Job Token
      Runner->>Gateway: GET runtime-descriptor + X-Job-Token
      Runner->>Grav: 读取 Paimon Catalog properties
      Runner->>Paimon: 执行服务端批准的 SQL
      Runner->>RWX: 原子发布结果文件
      Runner->>Gateway: FINISHED/FAILED + result metadata + Job Token
      Gateway->>PG: 幂等状态转换、结果元数据、审计
    end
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

Gateway 启动和定时任务会恢复 dispatch/cancellation outbox，并按持久化 `execution_backend` 分别处理。Flink 读取 CR；Pekko 使用 V13 的 `execution_owner + execution_lease_until` 作为 DB-time fencing token，只恢复 lease 已过期且 owner 非空的活动 work。scheduler 暂停、进程失速或数据库不可用可能使当前 worker 安全失主；续租条件更新失败后，旧 worker 不能发布结果或提交终态。ownerless 活动 PEKKO 不会被自动视作 orphan。

`gateway.execution.preview-backend` 只决定新 PREVIEW；`pekko.enabled` 决定 PEKKO backend、取消、续租和恢复是否装配。第一阶段回滚使用 `preview-backend=flink, pekko.enabled=true`，保留 PQS/token/base URL/recovery 直至活动 PEKKO 为 0；第二阶段才设 `pekko.enabled=false` 并可下线 PQS/token。禁用时数据库仍有活动 PEKKO 必须 fail-fast。真实 PostgreSQL 多副本 lease 行为尚未验证，属于 `external_blocked`。

V13 升级门禁必须先读 Flyway history 和 `information_schema.columns`。若 `execution_owner` 尚不存在，数据库仍是 V12/中间 preview schema：所有活动 PEKKO 都视为 ownerless，只能用不引用 owner 列的 `execution_backend/status` 查询，并由仍兼容 V12 的控制面排空到 0 后才迁移。若列已存在，再检查 V13 ownerless active；最终 Gateway 对非空结果 fail-fast。迁移后发现 ownerless 时，只能经审批使用已验证兼容控制面排空，或恢复备份/专门迁移工具，禁止手工更新状态、owner 或 lease。

## 部署拓扑限制

Kustomize base 包含 2 副本 Gateway、Web、单实例 PostgreSQL、Gravitino、Pekko Query Server、Flink Session 集群、RBAC、default-deny NetworkPolicy、Ingress/TLS 引用和 PVC。base 明确保持 `GATEWAY_EXECUTION_PREVIEW_BACKEND=flink` 与 `PEKKO_ENABLED=false`；环境 overlay 只有同时提供 `pekko-service-token`、可读 warehouse 并显式设置 `preview-backend=pekko, pekko.enabled=true` 才能启用新路径。仓库另提供不含 Secret 值的两阶段回滚 overlay。详见 [部署手册](../DEPLOYMENT.md)。

macOS 的纯 JDK 17 默认文件系统 provider 不提供 `SecureDirectoryStream`。Gateway 会以 `NOFOLLOW_LINKS` 与 `fileKey` 在发布/清理边界失败关闭并检测目录替换，但无法完全消除同 UID 恶意进程在检查与 atomic move 之间执行 rename 的竞态；这是已知残余风险，必须通过 Gateway 独占、权限隔离的结果根和容器/Pod UID 隔离缓解。
