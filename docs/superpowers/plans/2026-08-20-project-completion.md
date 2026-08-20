# Paimon Gateway 全项目收尾实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 交付可构建、可测试、可部署的 Paimon Safe Query Gateway，包括后端、QueryRunner、Vue 工作台、部署清单、运维文档和可复现验收证据。

**Architecture:** 保持 Spring Boot 模块化单体 Gateway 与独立 Flink QueryRunner；前端使用 Vue 3 单页应用。Gateway 统一负责认证、授权、SQL 风控、元数据、任务生命周期、结果访问与审计；Flink Operator 负责作业生命周期；共享结果使用统一 URI 契约。

**Tech Stack:** Java 17、Spring Boot 3.2.x、Flyway、PostgreSQL、Redis/Caffeine、Fabric8 Kubernetes Client、Flink/Paimon、Vue 3、Vite、TypeScript、Vitest、Playwright、Docker、Kubernetes。

**Spec:** `docs/design/01-product-scope.md` 至 `docs/design/08-delivery-roadmap.md`

## Global Constraints

- Java 后端固定使用 Java 17；不得降低编译版本。
- 用户 SQL 只允许单条 `SELECT`、`SHOW`、`DESCRIBE`；Preview 最大 1,000 行。
- 租户、用户、结果路径、Kubernetes 资源名均由可信服务端上下文产生。
- Gateway 不向浏览器返回 Catalog 凭据、对象存储密钥或 Job Token。
- Query Job 状态事件按 `(queryId, attempt, eventId)` 幂等，终态不得回退。
- 自动化验证与真实基础设施验证分开报告；无真实集群时标记 `external_blocked`。
- 每个任务只提交其明确文件；`target/`、`node_modules/`、`.superpowers/sdd/`、`.omc/` 不进入产品提交。

## 当前已完成基线

- Gateway 查询主链路、SQL 风控、Gravitino 元数据、任务状态机与结果生命周期。
- QueryRunner Preview/Export、Flink Session/Application Job 编排。
- Gateway 66 项测试、Runner 8 项测试、契约 E2E 2 项测试通过。
- 已知外部缺口：尚未连接真实 Kubernetes/Flink Operator、Gravitino、PostgreSQL 和共享存储。

---

### Task 1: 仓库卫生与基线复审

**Files:**
- Modify: `.gitignore`
- Remove from tracking: `.omc/state/*`
- Remove from tracking: `.superpowers/sdd/2026-08-15-paimon-gateway-mvp/task-6-report.md`
- Create: `docs/reports/2026-08-20-baseline-review.md`

**Interfaces:**
- Consumes: 当前 `codex/paimon-gateway-mvp` 分支。
- Produces: 无过程产物污染、可复现的代码基线。

- [ ] 写检查脚本断言 Git 不跟踪 `target/`、`.omc/`、`.superpowers/sdd/`。
- [ ] 更新 `.gitignore`，仅取消跟踪上述过程文件，不删除用户工作区中的本地文件。
- [ ] 使用 Java 17 运行 `mvn -f gateway-api/pom.xml test` 与 `mvn -f query-runner/pom.xml test`。
- [ ] 记录测试数量、提交范围和外部验证缺口到基线报告。
- [ ] 提交：`chore: clean repository baseline`。

### Task 2: JWT 认证与可信租户上下文

**Files:**
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/auth/SecurityConfig.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/auth/JwtAuthenticationFilter.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/auth/JwtTokenService.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/auth/AuthController.java`
- Create: `gateway-api/src/test/java/com/company/paimon/gateway/auth/AuthControllerMvcTest.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/TrustedRequestContextResolverConfiguration.java`

**Interfaces:**
- Consumes: `TrustedRequestContextResolver`。
- Produces: `POST /api/auth/login`、`GET /api/auth/me`，以及由 JWT claim 产生的 `tenantId/requesterId`。

- [ ] 先写 MockMvc 测试：无 Token 返回 401、非法 Token 返回 401、有效 Token 生成可信上下文、请求体伪造租户无效。
- [ ] 实现 HS256 Token 签发/校验，密钥只能来自环境配置且启动时校验最小长度。
- [ ] 将元数据、查询、结果接口接入统一安全配置；`/internal/**` 继续使用 Job Token。
- [ ] 运行 `mvn -f gateway-api/pom.xml test -Dtest='*Auth*,*ControllerMvcTest'`，预期全部通过。
- [ ] 提交：`feat: add trusted jwt authentication`。

### Task 3: 策略管理与审计闭环

**Files:**
- Create: `gateway-api/src/main/resources/db/migration/V3__policy_and_audit.sql`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/policy/TablePolicyService.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/policy/PolicyController.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/audit/QueryAuditService.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/audit/AuditController.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/policy/PolicyAuditIT.java`

**Interfaces:**
- Consumes: JWT 可信上下文、`TablePolicy`、Query Job 事件。
- Produces: 策略 CRUD、版本化策略快照、拒绝/提交/下载/取消审计查询。

- [ ] 写 Flyway/H2 PostgreSQL-mode 测试，验证策略版本、审计不可变记录和租户隔离。
- [ ] 将 `ConfiguredTenantPolicyResolver` 改为数据库服务，并保留测试配置适配器。
- [ ] 在 SQL 决策、提交、回调、下载、取消处写入审计事件；SQL 只保存 hash 与脱敏摘要。
- [ ] 运行 `mvn -f gateway-api/pom.xml verify -Dtest=PolicyAuditIT`。
- [ ] 提交：`feat: add policy and audit lifecycle`。

### Task 4: Paimon 运行态元数据

**Files:**
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/metadata/PaimonRuntimeMetadataService.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/metadata/PaimonRuntimeMetadataController.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/metadata/PaimonRuntimeMetadataServiceTest.java`

**Interfaces:**
- Consumes: Runtime Descriptor、Query submission、结果读取。
- Produces: snapshots、schemas、options、partitions、files 摘要 API。

- [ ] 写测试证明系统表名称来自固定枚举，客户端不能注入任意后缀或 SQL。
- [ ] 缓存 TTL：snapshots 45 秒、schemas/options 5 分钟、partitions 3 分钟；files 不全量缓存且硬限制 100 行。
- [ ] 缓存未命中时创建 `RUNTIME_METADATA` 任务并返回 202；命中时返回 200。
- [ ] 运行 metadata 与 SQL 风控测试套件。
- [ ] 提交：`feat: add paimon runtime metadata`。

### Task 5: Vue 前端骨架与认证

**Files:**
- Create: `web/package.json`
- Create: `web/src/main.ts`
- Create: `web/src/router/index.ts`
- Create: `web/src/stores/auth.ts`
- Create: `web/src/views/LoginView.vue`
- Create: `web/src/layouts/AppLayout.vue`
- Test: `web/src/views/LoginView.spec.ts`

**Interfaces:**
- Consumes: `/api/auth/login`、`/api/auth/me`。
- Produces: 登录、Token 内存/安全存储策略、路由守卫与基础布局。

- [ ] 用 Vitest 写登录成功、401、刷新身份和路由守卫测试。
- [ ] 实现 Vue 3 + Vite + TypeScript，API 基址从 `VITE_API_BASE_URL` 读取。
- [ ] 不把 Job Token、Catalog 密钥或结果签名写入持久化浏览器存储。
- [ ] 运行 `npm --prefix web test -- --run` 与 `npm --prefix web run build`。
- [ ] 提交：`feat: add web authentication shell`。

### Task 5A: 查询运维 API 与稳定错误契约

**Why added:** 对当前 Controller、Store 和测试的只读盘点证明，原计划假设的任务状态、列表和详情 API 尚不存在；继续直接实现 Tasks 6–7 会产生无法工作的假页面。

**Files:**
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryJobStore.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/JdbcQueryJobStore.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryLifecycleService.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryLifecycleController.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/common/ApiExceptionHandler.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/job/QueryOperationsControllerMvcTest.java`
- Test: `gateway-api/src/test/java/com/company/paimon/gateway/policy/PolicyAuditIT.java`

**Interfaces:**
- `GET /api/queries?limit=`：只返回当前 JWT 租户且当前 requester 可见的任务，按更新时间倒序，limit 默认 100、最大 500。
- `GET /api/queries/{queryId}?attempt=`：返回可见任务详情、终态信息和可下载状态；不得返回 SQL 原文、policy snapshot、CR 名称、结果 URI、Token 或凭据。
- `GET /api/queries/{queryId}/status?attempt=`：返回轮询所需的最小状态、更新时间和稳定失败摘要。
- API 错误统一为稳定、无敏感信息的 JSON `{code,message}`，覆盖 400/401/403/404/409/410；不暴露异常栈、SQL、Token 或凭据。
- 终态 `REJECTED|FINISHED|FAILED|CANCELLED|TIMEOUT|CLEANED` 不允许取消；冲突返回 409。

- [ ] 先写失败测试证明租户/requester 隔离、列表上限、状态轮询、稳定错误体、敏感字段缺失和终态取消冲突。
- [ ] Store 查询使用参数绑定并保持 PostgreSQL/H2 兼容；不新增第二套任务状态来源。
- [ ] 失败摘要只使用受控状态/错误分类；当前没有可信持久化错误详情时不得伪造 Runner 原因。
- [ ] 运行 Query、Policy/Audit 集成测试及 Gateway 全套验证。
- [ ] 提交：`feat: add query operations api`。

### Task 6: 元数据浏览与 SQL 工作台

**Files:**
- Create: `web/src/views/MetadataView.vue`
- Create: `web/src/views/SqlWorkbenchView.vue`
- Create: `web/src/services/metadata.ts`
- Create: `web/src/services/query.ts`
- Test: `web/src/views/MetadataView.spec.ts`
- Test: `web/src/views/SqlWorkbenchView.spec.ts`

**Interfaces:**
- Consumes: 静态/运行态元数据 API、`POST /api/queries`、任务状态 API。
- Produces: 元数据树、表详情、SQL Preview/Export、拒绝原因与结果预览。

- [ ] 测试租户外资源不显示、查询 202 后轮询、拒绝原因展示、Preview 不允许用户扩大服务端限制。
- [ ] 实现 Catalog/Schema/Table 懒加载和运行态元数据标签页。
- [ ] 实现 SQL 编辑、Preview/Export 按钮、状态轮询与结果展示。
- [ ] 运行前端测试和构建。
- [ ] 提交：`feat: add metadata and sql workbench`。

### Task 7: 任务、策略、审计与 Dashboard 页面

**Files:**
- Create: `web/src/views/JobsView.vue`
- Create: `web/src/views/JobDetailView.vue`
- Create: `web/src/views/PoliciesView.vue`
- Create: `web/src/views/AuditView.vue`
- Create: `web/src/views/DashboardView.vue`
- Test: `web/src/views/JobsView.spec.ts`
- Test: `web/src/views/PoliciesView.spec.ts`

**Interfaces:**
- Consumes: Job、取消、下载、策略、审计 API。
- Produces: 运维闭环页面。

- [ ] 测试终态不可取消、过期结果不可下载、策略保存冲突提示和审计租户隔离。
- [ ] 实现任务列表/详情、取消、下载和失败摘要。
- [ ] 实现策略 CRUD、审计筛选和只读 Dashboard 指标。
- [ ] 运行前端全套测试与构建。
- [ ] 提交：`feat: complete web operations console`。

### Task 7A: Flink 运行时恢复与可部署配置

**Why added:** 只读部署盘点证明 `FlinkStatusReconciler` 未注册为 Bean 且没有调度/CR 读取入口；Runner image、jar URI、Session Deployment 和 Export ServiceAccount 仍硬编码，Job Token 也没有过期时间。直接进入容器化会得到可构建但不能可靠恢复或安全配置的部署包。

**Files:**
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/JobTokenService.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/QueryJobStore.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/job/JdbcQueryJobStore.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/flink/FlinkJobGateway.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/flink/Fabric8FlinkJobGateway.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/flink/FlinkStatusReconciler.java`
- Create: `gateway-api/src/main/java/com/company/paimon/gateway/flink/FlinkStatusRecovery.java`
- Modify: `gateway-api/src/main/java/com/company/paimon/gateway/GatewayRuntimeConfiguration.java`
- Modify: `gateway-api/src/main/resources/application.yml`
- Test: focused unit, Fabric8 resource, scheduler and PostgreSQL-mode integration tests.

**Interfaces:**
- Runner image、`local:///opt/flink/usrlib/paimon-query-runner.jar`、Session Deployment、Flink ServiceAccount 与 recovery batch/interval 均来自受校验配置，不再使用 Registry 占位镜像名或 `/opt/flink/lib` 硬编码 Runner JAR。
- Store 以有界批次返回 `SUBMITTED|RUNNING` 的可协调任务；Recovery 按 CR 类型/名称读取实际状态，仅把匹配 label/attempt 的终态通过现有幂等状态机写回。
- CR 不存在、非终态、标签不匹配或暂时读取失败均不得伪造终态；单个失败不阻塞批次其余任务。
- Job Token 使用带版本、过期时间、queryId 与 attempt 绑定的 HMAC 格式；默认 24 小时且可配置，解析有界、常量时间验签，过期 Token 不得读取 descriptor 或提交 callback。

- [ ] 先写失败测试证明无调度恢复、硬编码部署字段和永久 Token 的当前行为。
- [ ] 验证 Preview/Runtime Metadata 的 `FlinkSessionJob` 与 Export `FlinkDeployment` 使用同一配置镜像/JAR；Export 明确 ServiceAccount 和共享 PVC。
- [ ] 验证 recovery 重启后可处理终态、并发 callback 幂等、缺失 CR 不误判、批次部分失败隔离。
- [ ] 运行 Gateway 全套与 Runner 回归。
- [ ] 提交：`feat: complete flink runtime recovery`。

### Task 8: 容器化与 Kubernetes 部署包

**Files:**
- Create: `gateway-api/Dockerfile`
- Create: `query-runner/Dockerfile`
- Create: `web/Dockerfile`
- Create: `infra/docker-compose.yml`
- Create: `infra/k8s/gateway-api.yaml`
- Create: `infra/k8s/gateway-web.yaml`
- Create: `infra/k8s/gravitino.yaml`
- Create: `infra/k8s/postgresql.yaml`
- Create: `infra/k8s/shared-results-pvc.yaml`
- Create: `infra/k8s/ingress.yaml`

**Interfaces:**
- Consumes: Gateway jar、Runner fat jar、Web dist。
- Produces: 本地 compose 与 Kubernetes 安装清单。

- [ ] 为三个镜像增加非 root 用户、健康检查和固定 Java/Node 基础版本。
- [ ] Secret 只引用名称，不在仓库写入真实密码、JWT 密钥或对象存储凭据。
- [ ] 使用 `docker compose config`、`kubectl apply --dry-run=client`、镜像构建验证语法。
- [ ] 添加共享结果 PVC 到 Gateway 与 Flink Pod template 的一致挂载路径。
- [ ] 提交：`feat: add deployment package`。

### Task 9: 集成验收与外部环境档位

**Files:**
- Modify: `infra/e2e/preview-export-cancel.sh`
- Create: `infra/e2e/full-stack-smoke.sh`
- Create: `docs/reports/2026-08-20-full-project-acceptance.md`

**Interfaces:**
- Consumes: 完整代码与部署包。
- Produces: 自动化验收报告和真实环境执行入口。

- [ ] 自动档：H2 PostgreSQL mode + WireMock K8s/Gravitino + 本地共享文件，覆盖登录、元数据、Preview、Export、取消、下载、审计。
- [ ] 真实档：仅在显式 `LIVE_E2E=true` 时连接非生产 K8s；脚本启动前打印 context/namespace 并要求精确确认。
- [ ] 运行 Gateway、Runner、Web 测试与构建，保存命令、测试数量和结果。
- [ ] 对未运行的真实档记录 `external_blocked`，不得写“生产可用”。
- [ ] 提交：`test: add full project acceptance`。

### Task 10: 文档、最终审查与提交收尾

**Files:**
- Modify: `README.md` 或根目录 `readme.md`
- Modify: `docs/README.md`
- Modify: `docs/design/02-target-architecture.md`
- Modify: `docs/design/07-deployment-operations.md`
- Modify: `docs/design/08-delivery-roadmap.md`
- Create: `docs/API.md`
- Create: `docs/CONFIGURATION.md`
- Create: `docs/DEPLOYMENT.md`
- Create: `docs/OPERATIONS.md`

**Interfaces:**
- Consumes: Task 1–9 的实际实现与验证证据。
- Produces: 新开发者可从零启动、部署、运维和排障的文档集。

- [ ] 更新架构图、目录结构、API、环境变量、迁移、部署、回滚和故障排查。
- [ ] 将路线图状态改为实际完成/外部阻塞，删除与代码冲突的旧说明。
- [ ] 执行全分支代码审查，修复所有 Critical/Important 问题并复审。
- [ ] 运行所有自动化验证，检查 `git diff --check` 与 Git 状态，只提交产品文件。
- [ ] 提交：`docs: finalize project delivery`。

## Definition of Done

- Gateway、Runner、Web 均可从干净检出构建。
- 自动化测试覆盖认证、授权、SQL 风控、元数据、Preview、Export、取消、下载、审计与清理。
- Docker/Compose/Kubernetes 清单通过静态验证，不包含真实密钥。
- 文档与代码接口一致，包含启动、配置、部署、运维与验收证据。
- 分支只剩被忽略的本地构建产物；所有计划内产品变更均已提交。
- 未执行真实集群验收时，最终状态明确为 `external_blocked`，不升级为“已上线”。
