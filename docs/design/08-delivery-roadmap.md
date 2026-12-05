# 交付状态与路线图

状态日期：2026-08-30。这里区分“仓库自动化已交付”“本机单节点基础设施已验证”和“生产形态已验证”；OrbStack Pekko-only 已完成，生产形态尚未完成。

## 已完成的仓库范围

| 阶段 | 状态 | 交付内容 |
| --- | --- | --- |
| 1 基线治理 | 完成 | 忽略构建/过程产物，基线报告与干净构建 |
| 2 身份边界 | 完成 | HS256 bootstrap 登录、可信 JWT tenant/requester、统一 401 |
| 3 策略与审计 | 完成 | 乐观并发策略版本、策略快照、不可变审计、租户隔离 |
| 4 运行态元数据 | 完成 | 固定 Paimon kind、202/200 生命周期、TTL/大小/路径防护 |
| 5 Web 认证 | 完成 | Vue 3 登录、会话版本化、路由守卫、同源 API |
| 5A 查询运维 API | 完成 | 列表/详情/状态/取消/下载和稳定错误契约 |
| 6 元数据与 SQL 工作台 | 完成 | 懒加载元数据、Preview/Export、轮询和有界结果处理 |
| 7 运维控制台 | 完成 | Jobs、Policies、Audit、Dashboard |
| 7A Flink 恢复 | 完成 | 可配置 Runner、限时 Job Token、dispatch/cancel/status 持久恢复、V11 lease |
| 7B Pekko 稳定性 | 完成 | 提交事务落库后异步 dispatch、Outbox 恢复、协议 v2、PQS 源端结果字节限制、Gateway 完整流复核和低基数投递指标 |
| 8 部署包 | 自动化已交付 | 可执行 JAR、Gateway/Web/QueryRunner/Gravitino/Pekko Query Server 五个服务镜像、Compose、Kustomize、RBAC/NetworkPolicy/RWX/Ingress；另有 test-only fixture 镜像；静态检查通过 |
| 9 验收 | 本机 Live 已完成 | Gateway/Runner/Web、纵向验收、JAR/部署/门禁/secret scan；OrbStack Pekko-only Live 已通过，Flink Live 未运行 |
| 10 文档 | 完成 | 入口、架构/API/配置/部署/运维、迁移、回滚、排障和证据边界 |

## 自动化证据

`infra/e2e/full-stack-smoke.sh` 是统一入口。2026-08-20 验收记录为：

- Gateway 208/208；
- QueryRunner 18/18；
- `FullProjectAcceptanceIT` 覆盖 Flink fallback，Flyway V1–V13 在 H2 PostgreSQL mode 完成；
- Web 11 个测试文件、116/116，生产构建通过；
- 本地 Docker 对真实 filesystem Paimon fixture 验证 marker 幂等：保留同一 warehouse volume 连续运行后仍精确为 `records=3`、`wide_records=256`、`splits=256`；无 marker 的不完整 warehouse 失败关闭；
- Pekko fixture/runtime 镜像的 JDK/JRE base 固定完整 RepoDigest，运行层不在线安装健康探针依赖；两轮 `--no-cache` 构建镜像 ID 一致；
- npm production audit 0 vulnerabilities；
- 部署静态验证、Live 负向门禁、Bash 语法、JAR 内容、Secret/Token/本机路径和 `git diff --check` 通过。

测试数量是当时基线，不是固定验收常量；后续应以 CI 命令输出和 [Pekko 验收报告](../reports/2026-08-29-pekko-paimon-sql-engine.md) 为准。Task 9 的自动化、后续目标绑定修复和本机 OrbStack Pekko-only Live 已交付；Flink/生产 Live tier 仍为 `external_blocked`。

2026-08-30 的 7B 当前工作树回归证据：Gateway 执行 311 项、0 失败（1 项按设计跳过），Pekko Query Server 164 项通过、QueryRunner 18 项通过、Web 118 项通过且生产构建成功；base 与 OrbStack overlay 均可由 `kubectl kustomize` 渲染。该证据证明仓库级回归与静态部署契约，不代表重新执行了 Kubernetes Live 或生产压力测试。

## external_blocked

以下没有真实证据，不能升级为“已部署”“可上线”或“生产就绪”：

- PostgreSQL 16 多副本竞争、`FOR UPDATE SKIP LOCKED`、连接池故障和备份恢复演练；
- Kubernetes/Flink Operator 的 Session/Application CR 调和、状态时序、重启和取消竞态；
- 外部 Gravitino 元数据后端、对象存储/HDFS Paimon warehouse；本地 filesystem Paimon fixture 不替代这些环境证据；
- RWX 多节点挂载、原子发布、容量和保留清理；
- 目标集群 CNI NetworkPolicy、RBAC 与 Operator/Ingress namespace label；本机 OrbStack 的 Pekko-only allow/deny 已通过；
- Ingress/TLS、外部 Secret controller、DNS 与证书轮换；
- 发布到 Registry 后的产物 digest、ImagePullSecret、镜像漏洞扫描与供应链签名；基础镜像 RepoDigest 已固定，但尚未发布服务镜像；
- 压测、容量、SLO、告警、灾备和长时间稳定性。

## 下一阶段执行顺序

1. 建立环境 overlay：不可变镜像 digest、域名、StorageClass、资源、NetworkPolicy 和外部 Secrets。
2. 在隔离 PostgreSQL 16 上执行 V1–V13、并发 claim/DB-time fencing lease、ownerless 升级门禁和备份恢复演练。
3. 在明确非生产集群验证 Flink CRD/Operator、RBAC/CNI、Session/Application Job 和 RWX。
4. 通过门禁运行 `preview-export-cancel.sh`，保存 context、namespace、镜像 digest、CR/PVC/日志证据。
5. 增加通用过期结果文件保留/清理机制及容量告警；当前只有取消路径清理和下载过期控制。
6. 完成 TLS/Secret 轮换、故障注入、负载和恢复演练，形成明确 SLO 后再做上线决策。

每一步都必须保存真实命令、版本、环境和结果；失败或未执行继续标记 `external_blocked`，不得用静态检查或模型判断替代。
