# 部署手册

本手册描述仓库提供的部署包及其边界。清单已通过静态验证，尚未在真实集群完成调和和查询验收；部署状态是 `external_blocked`，不能据此宣称生产就绪。

## 产物和固定版本

| 产物 | 基础镜像/版本 | 端口与关键路径 |
| --- | --- | --- |
| `paimon-gateway-api:1.0.0` | build `maven:3.9.11-eclipse-temurin-17`；runtime `eclipse-temurin:17.0.16_8-jre-jammy` | 8080；JAR `/app/gateway-api.jar`；结果 `/results` |
| `paimon-query-runner:1.0.0` | `flink:1.19.1-scala_2.12-java17` + Paimon `1.2.0` | Runner `/opt/flink/usrlib/paimon-query-runner.jar`；connector `/opt/flink/lib/paimon-flink-1.19-1.2.0.jar` |
| `paimon-gateway-web:1.0.0` | build `node:22.19.0-bookworm-slim`；runtime `nginxinc/nginx-unprivileged:1.29.1-alpine3.22` | 8080；`/healthz` |
| `paimon-gravitino:1.2.0` | `apache/gravitino:1.2.0` 的非 root 包装 | 8090；`/api/version` |
| PostgreSQL | `postgres:16.10-alpine3.22` | 5432 |

构建：

```bash
docker build -t paimon-gateway-api:1.0.0 gateway-api
docker build -t paimon-query-runner:1.0.0 query-runner
docker build -t paimon-gateway-web:1.0.0 web
docker build -t paimon-gravitino:1.2.0 infra/gravitino
```

Gateway、Web 和 Flink workload 使用非 root 用户、禁止权限提升并丢弃 Linux capabilities；Gateway/Web 根文件系统只读并挂载可写 `/tmp`。Runner 健康状态来自 Flink CR/JobManager，而不是伪造 HTTP healthcheck。

## Docker Compose：仅控制面 smoke

```bash
cp infra/.env.example infra/.env
# 编辑 infra/.env；不要提交
docker compose --env-file infra/.env -f infra/docker-compose.yml config
docker compose --env-file infra/.env -f infra/docker-compose.yml up --build -d
docker compose --env-file infra/.env -f infra/docker-compose.yml ps
curl --fail http://127.0.0.1:8080/healthz
```

停止但保留数据卷：

```bash
docker compose --env-file infra/.env -f infra/docker-compose.yml down
```

Compose 只运行 PostgreSQL、Gravitino、Gateway 和 Web。Gateway 仍使用 Kubernetes Client 创建 Flink CR，Compose 的 `query-results` 命名卷也不会与 Kubernetes Pod 共享，因此登录/策略/API/UI 可 smoke，但 Preview、Export 和运行态元数据不能据此验收。不要使用 `down -v`，除非已经明确批准删除本地 PostgreSQL、Gravitino 和结果卷。

## Kubernetes 前置条件

- Kubernetes 集群及 `kubectl`/Kustomize；
- Flink Kubernetes Operator，已安装 `flink.apache.org/v1beta1` 的 `FlinkDeployment` 和 `FlinkSessionJob` CRD；
- 可拉取四个环境镜像的 Registry/ImagePullSecret；
- 支持 `ReadWriteMany` 的 StorageClass，Gateway、Session Job 和 Application Job 可同时挂载；
- ingress-nginx，namespace 名称和 label 与清单 NetworkPolicy 相符；
- TLS Secret/证书控制器；
- 外部 Secret 管理器或受控 Secret 注入；
- 支持清单 NetworkPolicy 的 CNI；
- 可访问真实 Paimon 仓库、Gravitino 和 PostgreSQL 的网络与凭据。

## 环境 overlay

`infra/k8s` 是 base，不应直接用于正式环境。overlay 至少要：

1. 将 `paimon-gateway-api:1.0.0`、`paimon-gateway-web:1.0.0`、`paimon-query-runner:1.0.0`、`paimon-gravitino:1.2.0` 替换为不可变 digest 或环境 Registry tag；
2. 同时修改 `configmap.yaml` 的 `RESULT_DOWNLOAD_BASE_URI` 和 `ingress.yaml` 的 host；
3. 指定确认支持 RWX 的 StorageClass、容量和备份策略；
4. 调整资源 requests/limits、Gateway 副本和 Flink slot/副本；
5. 按集群实际 Operator namespace、DNS、API Server 和 ingress controller label 修订 NetworkPolicy；
6. 通过 Secret controller 创建 `paimon-gateway-secrets` 与 `paimon-gateway-tls`，不要在 Git 中添加 Secret manifest；
7. 对 PostgreSQL 和 Gravitino 使用外部托管/高可用后端。base 中 PostgreSQL 是单实例，Gravitino 使用持久化到 RWO PVC 的嵌入式 H2 元数据，仅适合非生产验证。

Gateway 和所有 Flink Pod 的结果挂载必须保持：

```text
PVC: paimon-query-results
mountPath: /results
RESULT_STORAGE_BASE_URI: file:///results/
RESULT_STORAGE_CLAIM_NAME: paimon-query-results
```

三者任一不一致都会导致 Runner 写入后 Gateway 无法验证/下载结果。

## Secret 与 TLS

base 只引用 `paimon-gateway-secrets` 的以下 key：

`postgres-password`、`jwt-secret`、`job-token-secret`、`result-signing-secret`、`bootstrap-password`。

`jwt-secret` 至少 32 UTF-8 字节。Secret 不应出现在 ConfigMap、Kustomize patch、容器参数或日志。Ingress 只把 `/` 路由给 Web，Web 只代理 `/api/` 并拒绝 `/internal/`；不要新增直接指向 Gateway `/internal/**` 的 Ingress。

Job Token 会作为 Flink CR argument 出现。Gateway Role 仅允许在当前 namespace 对 `flinksessionjobs/flinkdeployments` 执行 `create,update,patch,delete,get`，无 Secret read 和通配权限；仍应把 CR read 视为敏感权限。

## 静态校验和发布

不修改集群的校验：

```bash
infra/scripts/verify-deployment.sh
kubectl kustomize infra/k8s > /tmp/paimon-gateway-rendered.yaml
kubectl apply --dry-run=client -k infra/k8s
```

完整 client dry-run 需要本机能发现 Flink CRD schema。`verify-deployment.sh` 还要求 Docker Compose、kubectl，并验证 RWX 路径、只读根文件系统、Flink 稳定 label、NetworkPolicy、PostgreSQL socket 挂载以及 `/internal` 不代理。

发布到明确的非生产 overlay 前：

```bash
kubectl --context <nonprod-context> kustomize <overlay-dir> > /tmp/paimon-gateway-rendered.yaml
kubectl --context <nonprod-context> apply --server-side --dry-run=server -f /tmp/paimon-gateway-rendered.yaml
kubectl --context <nonprod-context> apply -f /tmp/paimon-gateway-rendered.yaml
```

真实 apply 会创建 namespace、PVC、workload、RBAC、NetworkPolicy、Ingress 和 Flink Session CR，属于外部变更，必须单独审批。本仓库自动化没有执行该操作。

## Flyway V1–V11

Gateway 启动时由 Flyway 按版本迁移；生产数据库必须先备份并保证只有受控实例执行迁移。

| 版本 | 作用 |
| --- | --- |
| V1 | `query_job`、幂等 `query_job_transition_event` |
| V2 | Export 格式、`query_result`、结果撤销和过期索引 |
| V3 | 版本化表策略、不可变查询审计与索引 |
| V4 | 审计 attempt/callback 身份及幂等约束 |
| V5 | Catalog/Schema/批准 SQL、提交 claim、durable dispatch outbox |
| V6 | 取消前 dispatch 状态、重试计数和 `next_attempt_at` |
| V7 | durable cancellation/cleanup 状态 |
| V8 | 运行态元数据请求、固定 kind、缓存/生成约束 |
| V9 | requester 查询列表索引 |
| V10 | 可协调任务索引 |
| V11 | `reconcile_after`、lease 和轮转索引 |

迁移只前进，没有仓库内 down migration。回滚应用镜像不等于回滚数据库 schema；先验证旧版本能读取当前 V11 schema。若不能，恢复整库备份并回滚应用属于单独的破坏性变更窗口。

## 发布检查

```bash
kubectl -n paimon-gateway get deploy,statefulset,pod,svc,ingress,pvc
kubectl -n paimon-gateway get flinkdeployment,flinksessionjob
kubectl -n paimon-gateway rollout status deployment/gateway-api --timeout=5m
kubectl -n paimon-gateway rollout status deployment/gateway-web --timeout=5m
kubectl -n paimon-gateway get flinkdeployment paimon-query-session -o yaml
kubectl -n paimon-gateway logs deployment/gateway-api --since=10m
```

健康端点：Gateway `/actuator/health/liveness`、`/actuator/health/readiness`；Web `/healthz`；Gravitino `/api/version`；PostgreSQL 使用 `pg_isready`；Flink 以 CR status、JobManager/TaskManager Pod 与日志为准。

仅在真实非生产目标、门禁变量和精确确认满足时运行 Live E2E；见 [运维手册](OPERATIONS.md)。

## 回滚

先停止新查询或限制入口，再记录当前 revision、镜像 digest 和 Flyway 版本：

```bash
kubectl -n paimon-gateway rollout history deployment/gateway-api
kubectl -n paimon-gateway rollout undo deployment/gateway-api
kubectl -n paimon-gateway rollout undo deployment/gateway-web
kubectl -n paimon-gateway rollout status deployment/gateway-api --timeout=5m
```

Runner 镜像由 Gateway 配置和 Session `FlinkDeployment` 同时引用，回滚时必须保持二者一致。不要删除 PVC、namespace 或数据库来“回滚”。若 V11 后数据库发生写入，恢复旧备份会丢失备份点后的任务、策略和审计，必须先评估并批准。

## 外部未验证项

`external_blocked`：真实 PostgreSQL 多副本 `SKIP LOCKED`；Flink Operator CR 状态时序；RWX 多节点可见性/原子 rename；CNI NetworkPolicy；Ingress/TLS；Secret controller；Registry/ImagePullSecret；托管 PostgreSQL/Gravitino；容器漏洞扫描；生产负载、容量、备份恢复演练。
