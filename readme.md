# Paimon Gateway

Paimon Gateway 是一个面向 Apache Paimon 的安全查询控制面：Spring Boot Gateway 负责身份、租户隔离、SQL 风控、策略、任务状态、结果签名与审计；单节点 Pekko Query Server 可直接执行受限 PREVIEW，Flink QueryRunner 保留 PREVIEW 回滚、Export 和运行态元数据；Vue 3 Web 提供操作台。

当前仓库已交付可重复的本地自动化、容器构建文件和 Kubernetes Kustomize base。Pekko-only overlay 已在本机 OrbStack Kubernetes 完成真实部署与查询、取消、Pod 故障恢复、RWO 持久化和 NetworkPolicy 正反向验收；它是单节点非生产证据。真实 PostgreSQL 多副本、Flink Operator、RWX 多节点、Ingress/TLS、外部 Secret/Registry 和生产容量仍为 `external_blocked`，因此不能宣称生产就绪。

## 组件与版本

| 组件 | 实现 |
| --- | --- |
| Gateway | Java 17、Spring Boot 3.2.5、Flyway、PostgreSQL、Fabric8 Kubernetes Client |
| QueryRunner | Java 17、Flink 1.19.1、Paimon 1.2.0 |
| Pekko Query Server | Java 17、Scala 2.13.12、Pekko 1.1.3、Calcite 1.39.0、Paimon 1.2.0 |
| Web | Node.js 22、Vue 3、Vite、TypeScript、Nginx 8080 |
| 元数据 | Gravitino 1.2.0，默认端口 8090 |
| 部署 | Docker Compose no-Flink PREVIEW、OrbStack Pekko-only overlay、Kustomize/Flink Kubernetes Operator base |

## 架构与数据流

Gateway 是唯一的用户控制面：浏览器只能经 Web 访问 `/api/**`；JWT 中解析出的租户和用户身份由服务端持有，不能由请求参数覆盖。Gateway 完成 SQL 校验、策略快照、任务/审计落库，并将 PREVIEW 路由到 Pekko 或 Flink；QueryRunner 仅使用 Gateway 已批准的任务描述执行 Flink 路径，并通过内部 Job Token 回调。完整信任边界、状态机和部署约束见 [目标架构与数据流](docs/design/02-target-architecture.md)。

```mermaid
flowchart LR
    U["用户 / 浏览器"] -->|"HTTPS /api + JWT"| W["Vue Web + Nginx"]
    W -->|"仅代理 /api"| G["Spring Boot Gateway"]
    G -->|"任务、策略、审计、恢复租约"| DB[("PostgreSQL")]
    G -->|"新 PREVIEW 路由 + 历史 PEKKO 生命周期"| Q["Pekko Query Server :8091"]
    Q -->|"Paimon native scan"| P[("Paimon 表")]
    Q -->|"有界 JSON stream"| G
    G -->|"原子发布 Pekko data.json"| V[("结果根 /results")]
    G -->|"Export / metadata / fallback"| K["Kubernetes API + Flink Operator"]
    K --> R["QueryRunner\nPreview / Export / Runtime metadata"]
    R -->|"Catalog properties"| M["Gravitino"]
    R -->|"Flink SQL"| P
    R -->|"Flink 结果"| V
    R -->|"内部回调 + Job Token"| G
    G -->|"签名下载前校验后流式返回"| V
    G -->|"状态 / 下载"| W
```

### SQL 工作台到 Preview 的真实链路

当前 OrbStack Pekko-only 环境设置 `gateway.execution.preview-backend=pekko` 和 `pekko.enabled=true`。工作台执行 PREVIEW 时，查询数据热路径是 `Web → Gateway → Pekko Query Server → Paimon Warehouse → Gateway → /results → Web`；Gravitino 只提供 Catalog 目录，PostgreSQL 只保存控制状态。

```mermaid
sequenceDiagram
    autonumber
    actor U as 用户
    participant W as SQL 工作台
    participant G as Gateway API
    participant M as Gravitino
    participant DB as PostgreSQL
    participant Q as Pekko Query Server
    participant P as Paimon Warehouse
    participant R as Result PVC /results

    U->>W: 选择 Catalog / Schema
    W->>G: GET /api/metadata/** + JWT
    G->>M: 查询 Catalog / Schema / Table
    M-->>G: 返回元数据目录
    G-->>W: 返回租户策略过滤后的目录

    U->>W: 输入 SQL，点击 Preview
    W->>G: POST /api/queries + SQL + JWT + Idempotency-Key
    G->>G: 鉴权、SQL 分析/重写、策略与行数校验
    G->>DB: 事务创建 QueryJob、策略快照和 Dispatch Outbox
    G-->>W: 202 Accepted + queryId
    G->>G: 有界后台执行器领取 Outbox
    G->>Q: POST /internal/v1/queries + service token + limits
    Q->>Q: Calcite 解析并生成只读物理计划
    Q->>P: 固定快照，规划投影/谓词/Splits
    P-->>Q: 并行返回 Row Batch
    Q-->>G: HTTP Chunked Preview JSON
    G->>R: 原子发布 data.json
    G->>DB: 写入 FINISHED、结果 URI、大小和校验信息

    loop 直到任务终态且结果可下载
        W->>G: GET /api/queries/{queryId}/status
        G->>DB: 读取任务和结果状态
        DB-->>G: RUNNING / FINISHED
        G-->>W: 状态 + downloadable
    end

    W->>G: GET /api/queries/{queryId}/download
    G->>DB: 校验租户、用户、结果有效期
    G-->>W: 返回短期签名 downloadUrl
    W->>G: GET /api/query-results/download + JWT
    G->>R: 校验签名、路径、大小和 SHA-256
    R-->>G: data.json
    G-->>W: columns / types / rows / truncated
    W->>W: 渲染 Preview 表格
```

| 组件 | 在 PREVIEW 链路中的职责 | 不承担的职责 |
| --- | --- | --- |
| Gravitino | 提供 Catalog、Schema、Table 元数据目录 | 不解析 SQL，不传输查询结果行 |
| PostgreSQL | 保存 QueryJob、策略快照、状态、审计和结果元数据 | 不保存 Paimon 表数据或 Preview 行 |
| Pekko Query Server | Calcite 规划、Paimon Split 读取、Pekko Streams 并行处理和 JSON 编码 | 不挂载或直接写入 `/results` |
| Paimon Warehouse | 保存 Snapshot、Manifest 和数据文件，并以只读方式挂载给查询服务 | 不管理用户鉴权和查询状态 |
| Gateway `/results` | 接收完整响应流，原子发布 `data.json`，签发并校验下载授权 | 不作为 Paimon 表的主存储 |

当前 Pekko 路径是受限的单表只读查询引擎，主要支持直接字段投影、`WHERE` 和字面量 `LIMIT`；JOIN、子查询、集合运算、`ORDER BY` 和 `OFFSET` 不属于当前支持范围。Export 和运行态元数据仍走 Flink。

Preview 可通过 `gateway.execution.preview-backend=pekko` 且 `pekko.enabled=true` 走 Pekko；运行态元数据和 Export 始终走 Flink。两个开关语义独立：前者只选择新 PREVIEW，后者保留 PEKKO backend、取消、DB-time owner lease 和恢复。回滚先设 `preview-backend=flink, pekko.enabled=true` 让历史 PEKKO 收敛，活动数为 0 后才设 `pekko.enabled=false` 并下线 PQS/token；禁用时若数据库仍有活动 PEKKO，Gateway 会 fail-fast。

公共提交接口在 QueryJob、策略快照和 Dispatch Outbox 同一事务持久化后立即返回 `202 Accepted`，由有界后台执行器异步调用 PQS；进程异常或瞬时投递失败时，周期性 Outbox 恢复器继续领取并重试。PQS 在 JSON 编码阶段执行 `maxResultBytes` 源端限制，Gateway 还会用相同上限校验完整响应流；只有全部 JSON 和字节校验通过后才原子发布 `data.json`。Pekko 不挂结果目录，浏览器也不能访问 `/internal/**`。

### 架构分层

```mermaid
flowchart TB
    subgraph L1["接入与展示层"]
      U["用户 / 浏览器"] --> W["Vue Web + Nginx\n只代理 /api"]
    end
    subgraph L2["安全控制面"]
      G["Spring Boot Gateway\nJWT · SQL 策略 · 任务状态机 · 审计"]
      DB[("PostgreSQL\n任务 · 策略 · 审计 · Outbox")]
      G <--> DB
    end
    subgraph L3["作业编排层"]
      K["Kubernetes API"] --> O["Flink Kubernetes Operator"]
      Q["Pekko Query Server\n单节点 PREVIEW"]
    end
    subgraph L4["Flink 计算层"]
      S["Session 集群\nPreview / 运行态元数据"]
      A["Application Job\nExport"]
    end
    subgraph L5["元数据、湖仓与结果层"]
      M["Gravitino"]
      P[("Paimon 表 / Warehouse")]
      R[("共享 RWX PVC /results")]
    end

    W --> G
    G --> K
    G --> Q
    O --> S
    O --> A
    S --> M
    S --> P
    Q --> P
    Q --> G
    A --> M
    A --> P
    A --> R
    S --> R
    R --> G
```

## 快速验证

先安装 Java 17、Maven、Node.js 22、npm、Docker Compose、kubectl/Kustomize 和 `rg`。全栈静态/组件验收与 no-Flink 容器 E2E 分别运行：

```bash
infra/e2e/full-stack-smoke.sh
infra/e2e/pekko-preview.sh
infra/e2e/orbstack-pekko-overlay-test.sh
```

`full-stack-smoke.sh` 跑 Gateway、Runner、Pekko、Web 及部署静态契约；`pekko-preview.sh` 才是真实 PostgreSQL + Gateway + Paimon fixture + Pekko 的 no-Flink E2E，会创建唯一 Compose project，验证结果 JSON、JOIN 拒绝、取消清理和查询服务停止失败，并在退出时清理自己的容器、网络、卷和临时镜像。它不复用旧 Gateway image：宿主 JDK 17 从现有 Maven 缓存构建当前 checkout JAR，再用固定 JRE digest 的 Task10 runtime-only Dockerfile 构建临时非 root 镜像。生产 Gateway Docker build 仍需 Maven Central 或批准的 mirror/cache；Docker 内 HTTP 403 是独立构建网络门槛，不降低 E2E 标准。测试数量以命令本轮实际输出为准。

有 OrbStack 且当前 context 为 `orbstack` 时，可运行 `infra/e2e/orbstack-pekko.sh`。脚本只管理带所有权标签的 `paimon-gateway` namespace，动态创建 Secret，构建当前 checkout 镜像，验证真实 Paimon PREVIEW、JOIN 拒绝、active cancel、PQS/Gateway Pod 强制删除恢复和 NetworkPolicy；成功后保留 namespace 供检查。它不会安装 Flink Operator、Ingress/TLS，也不会操作其他 namespace。

也可以分别构建：

```bash
mvn -f gateway-api/pom.xml clean verify
mvn -f query-runner/pom.xml clean verify
(cd pekko-query-server && sbt -batch clean test assembly verifyAssemblyContents)
npm --prefix web ci
npm --prefix web test -- --run
npm --prefix web run build
```

## 可执行 JAR 与外部配置

构建后无需修改 JAR，即可让服务器上的 `application-prod.yml` 随时维护；配置修改后需要重启进程，项目未启用运行时热刷新。

外部目录方式（目录参数必须以 `/` 结尾，会搜索该目录中的配置文件）：

```bash
java -jar gateway-api/target/gateway-api-1.0.0-SNAPSHOT.jar \
  --spring.profiles.active=prod \
  --spring.config.additional-location=file:/srv/paimon-gateway/config/
```

精确文件方式：

```bash
java -jar gateway-api/target/gateway-api-1.0.0-SNAPSHOT.jar \
  --spring.profiles.active=prod \
  --spring.config.additional-location=file:/srv/paimon-gateway/config/application-prod.yml
```

`additional-location` 在保留 JAR 内默认配置的同时增加外部来源；命令行参数优先于环境变量，环境变量优先于配置文件，外部追加位置优先于 JAR 内同名配置。配置文件应由服务账号拥有、目录建议 `0750`、文件建议 `0640`，不得提交密钥。完整示例、优先级和 systemd 注意事项见 [配置手册](docs/CONFIGURATION.md)。

Pekko Query Server 的 assembly 必须使用绝对外部 HOCON 启动：`java -Dconfig.file=/srv/paimon-query/application-prod.conf -jar ...`。容器固定挂载 `/etc/paimon-query/application-prod.conf`，只在内部 8091 提供 health 与 versioned query API。

## 本地控制面 smoke

复制并填写不入库的环境文件，然后启动 Compose：

```bash
cp infra/.env.example infra/.env
docker compose --env-file infra/.env -f infra/docker-compose.yml config
docker compose --env-file infra/.env -f infra/docker-compose.yml up --build
```

访问 `http://localhost:8080`。Compose 默认设置 `GATEWAY_PREVIEW_BACKEND=pekko`、`PEKKO_ENABLED=true` 并创建真实 filesystem Paimon fixture，因此可以执行 PREVIEW；EXPORT 和运行态元数据仍需要 Flink/Kubernetes。测试 token 只限隔离本地环境，不能带入共享/生产部署。

Kubernetes base 保持 `FLINK + PEKKO_ENABLED=false`，两阶段回滚示例见 `infra/k8s-overlays/pekko-rollback-stage-{1,2}`。Flyway V13 不会自动认领 ownerless 活动 PEKKO；正常从最后正式版升级不会产生这类记录，禁止从可能写入它们的中间未发布 preview build 直接滚动，必须先停提交并排空或受控处置。完整 SQL 检查与顺序见 [部署手册](docs/DEPLOYMENT.md)。

本机 Pekko-only 集群访问方式：

```bash
kubectl -n paimon-gateway port-forward svc/gateway-web 18080:8080
# 浏览器访问 http://127.0.0.1:18080
```

该 overlay 使用单副本 Gateway 和 RWO PVC，只用于开发/验收；删除 `paimon-gateway` namespace 会同时删除其数据库、warehouse 和结果 PVC 数据，执行前必须另行确认。

## 文档入口

- [文档索引](docs/README.md)
- [目标架构与数据流](docs/design/02-target-architecture.md)
- [API 契约](docs/API.md)
- [配置手册](docs/CONFIGURATION.md)
- [部署手册](docs/DEPLOYMENT.md)
- [运维与排障](docs/OPERATIONS.md)
- [自动化验收报告](docs/reports/2026-08-20-full-project-acceptance.md)

真实环境执行入口 `infra/e2e/preview-export-cancel.sh` 会产生查询和 Flink CR；仅允许在明确的非生产 context/namespace、精确确认且 `LIVE_E2E=true` 时运行。不要把 `/internal/**` 暴露给浏览器或公网。
