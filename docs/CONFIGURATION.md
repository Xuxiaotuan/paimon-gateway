# 配置手册

Gateway 使用 Spring Boot 3.2 外部化配置。服务器配置应放在 JAR 外；修改后重启 Gateway 才会生效，当前没有 Spring Cloud Config、`/refresh` 或文件热加载。

## 推荐的外部 `application-prod.yml`

```yaml
spring:
  datasource:
    url: jdbc:postgresql://db.internal:5432/paimon_gateway
    username: paimon_gateway
    password: ${DB_PASSWORD}

gateway:
  base-url: https://gateway.internal.example
  execution:
    preview-backend: flink
  auth:
    enabled: true
    jwt-secret: ${JWT_SECRET}
    bootstrap:
      username: ${BOOTSTRAP_USERNAME}
      password: ${BOOTSTRAP_PASSWORD}
      tenant-id: default
      requester-id: admin
  job-token-secret: ${JOB_TOKEN_SECRET}
  job-token-lifetime: 24h

pekko:
  enabled: false

pekko-query:
  base-url: http://pekko-query-server:8091
  service-token: ${PEKKO_QUERY_SERVICE_TOKEN}
  execution-lease-duration: 90s
  execution-lease-renew-interval: 20s
  recovery-batch-size: 100
  recovery-interval-ms: 30000

gravitino:
  base-url: http://gravitino.internal:8090
  metalake: default

flink:
  namespace: paimon-gateway
  runner-image: registry.internal/paimon-query-runner:1.0.0
  runner-jar-uri: local:///opt/flink/usrlib/paimon-query-runner.jar
  session-deployment-name: paimon-query-session
  service-account: flink-runtime
  recovery-enabled: true
  recovery-batch-size: 100
  recovery-interval-ms: 30000

runtime-descriptor:
  max-rows: 1000
  callback-url: http://gateway-api:8080/internal/query-events

result-storage:
  base-uri: file:///results/
  claim-name: paimon-query-results

result-access:
  lifetime: 5m
  signing-secret: ${RESULT_SIGNING_SECRET}
  download-base-uri: https://paimon-gateway.example.com/api/query-results/download

management:
  endpoints:
    web:
      exposure:
        include: health,info
```

示例只引用进程环境中的密钥。不要把实际密码、JWT 密钥、Job Token 密钥或签名密钥写进仓库、命令行历史、镜像层或普通 ConfigMap。

## JAR 启动

先用 Java 17 构建可执行 Spring Boot JAR：

```bash
mvn -f gateway-api/pom.xml clean package
```

目录方式：

```bash
java -jar gateway-api/target/gateway-api-1.0.0-SNAPSHOT.jar \
  --spring.profiles.active=prod \
  --spring.config.additional-location=file:/srv/paimon-gateway/config/
```

目录 URI 必须以 `/` 结尾。Spring 会把它当作配置目录，并按激活 profile 查找 `application.yml`、`application-prod.yml` 等文件。

只加载指定文件作为追加位置：

```bash
java -jar gateway-api/target/gateway-api-1.0.0-SNAPSHOT.jar \
  --spring.profiles.active=prod \
  --spring.config.additional-location=file:/srv/paimon-gateway/config/application-prod.yml
```

`spring.config.additional-location` 保留 JAR 内 `application.yml` 并追加外部来源；不要误用 `spring.config.location`，后者会替换默认搜索位置。与本项目最相关的优先顺序从高到低为：

1. 命令行 `--name=value`；
2. Java system properties 和操作系统环境变量；
3. 外部追加位置中的 profile 文件与普通文件；
4. JAR 内 profile 文件与 `application.yml`；
5. 代码中的 `@Value` 默认值。

同一位置中 profile-specific 文件优先于普通文件。配置变更后执行受控重启，例如 `systemctl restart paimon-gateway`；重启前先用同一 JAR 和环境在预发布目录验证启动。不要通过开放 Actuator 修改配置，本项目只暴露 `health,info`。

建议由专用服务账号运行：

```bash
chown -R paimon-gateway:paimon-gateway /srv/paimon-gateway/config
chmod 0750 /srv/paimon-gateway/config
chmod 0640 /srv/paimon-gateway/config/application-prod.yml
```

如果配置文件直接包含敏感值，进一步限制备份、日志采集和读取权限；更推荐由 Secret 管理器注入环境变量。不要把 Secret 作为 `ps` 可见的命令行参数。

## Gateway 配置表

Spring relaxed binding 允许把属性名转换为大写下划线环境变量。表中的默认值来自当前 `application.yml` 或代码；标注“必须外部提供”的值在认证启用时为空会导致启动失败。

| 属性 | 环境变量 | 默认值 | 约束/用途 |
| --- | --- | --- | --- |
| `spring.datasource.url` | `SPRING_DATASOURCE_URL` | 无 | PostgreSQL JDBC URL |
| `spring.datasource.username` | `SPRING_DATASOURCE_USERNAME` | 无 | 数据库用户 |
| `spring.datasource.password` | `SPRING_DATASOURCE_PASSWORD` | 无 | Secret |
| `gateway.base-url` | `GATEWAY_BASE_URL` | `http://localhost:8080` | Gateway 集群内绝对地址，用于 Flink descriptor URL |
| `gateway.auth.enabled` | `GATEWAY_AUTH_ENABLED` | `true` | 关闭后 API 不建立可信上下文，只适用于有测试替身的受控测试 |
| `gateway.auth.jwt-secret` | `GATEWAY_AUTH_JWT_SECRET` | 空 | 认证启用时必须至少 32 UTF-8 字节 |
| `gateway.auth.bootstrap.username` | `GATEWAY_AUTH_BOOTSTRAP_USERNAME` | 空 | 认证启用时必填 |
| `gateway.auth.bootstrap.password` | `GATEWAY_AUTH_BOOTSTRAP_PASSWORD` | 空 | 认证启用时必填 Secret |
| `gateway.auth.bootstrap.tenant-id` | `GATEWAY_AUTH_BOOTSTRAP_TENANT_ID` | 空 | JWT 的可信租户 claim |
| `gateway.auth.bootstrap.requester-id` | `GATEWAY_AUTH_BOOTSTRAP_REQUESTER_ID` | 空 | JWT 的可信请求人 claim |
| `gateway.job-token-secret` | `GATEWAY_JOB_TOKEN_SECRET` | 本地开发占位值 | 部署时必须覆盖；HMAC Job Token Secret |
| `gateway.job-token-lifetime` | `GATEWAY_JOB_TOKEN_LIFETIME` | `24h` | 正值，最大 7 天 |
| `gateway.execution.preview-backend` | `GATEWAY_EXECUTION_PREVIEW_BACKEND` | `flink` | `flink|pekko`；只影响新 PREVIEW，EXPORT/运行态元数据保持 Flink |
| `pekko.enabled` | `PEKKO_ENABLED` | `false` | 是否装配 Pekko 执行、取消和恢复能力；`false` 且数据库仍有活动 PEKKO attempt 时启动失败 |
| `pekko-query.base-url` | `PEKKO_QUERY_BASE_URL` | `http://localhost:8091` | `pekko.enabled=true` 时使用的绝对 HTTP(S) origin |
| `pekko-query.service-token` | `PEKKO_QUERY_SERVICE_TOKEN` | 空 | `pekko.enabled=true` 时必填；与查询服务一致的内部 Bearer Secret |
| `pekko-query.timeout` | `PEKKO_QUERY_TIMEOUT` | `30s` | 正值；覆盖 headers 与完整 response entity |
| `pekko-query.max-result-bytes` | `PEKKO_QUERY_MAX_RESULT_BYTES` | `2097152` | Gateway 流式发布字节上限，正值 |
| `pekko-query.terminal-event-attempts` | `PEKKO_QUERY_TERMINAL_EVENT_ATTEMPTS` | `5` | FINISHED/FAILED/TIMEOUT 终态事件的正整数投递预算；FINISHED 耗尽时先补偿删除已发布结果 |
| `pekko-query.terminal-event-retry-delay` | `PEKKO_QUERY_TERMINAL_EVENT_RETRY_DELAY` | `100ms` | 终态事件重试的正值基础退避；重试由 Gateway 自有 scheduler 执行 |
| `pekko-query.execution-lease-duration` | `PEKKO_QUERY_EXECUTION_LEASE_DURATION` | `90s` | 基于数据库时间的 ownership lease；必须为正值 |
| `pekko-query.execution-lease-renew-interval` | `PEKKO_QUERY_EXECUTION_LEASE_RENEW_INTERVAL` | `20s` | ownership 续租周期；必须小于 lease duration 的三分之一 |
| `pekko-query.recovery-batch-size` | `PEKKO_QUERY_RECOVERY_BATCH_SIZE` | `100` | 每轮恢复过期且已有 owner 的活动 PEKKO attempt 上限 |
| `pekko-query.recovery-interval-ms` | `PEKKO_QUERY_RECOVERY_INTERVAL_MS` | `30000` | PEKKO 定时恢复扫描间隔 |
| `gravitino.base-url` | `GRAVITINO_URL` | `http://localhost:8090` | Gravitino HTTP 地址 |
| `gravitino.metalake` | `GRAVITINO_METALAKE` | `default` | metalake 名称 |
| `metadata.cache.max-size` | `METADATA_CACHE_MAX_SIZE` | `256` | 过滤后静态元数据缓存容量 |
| `metadata.cache.ttl` | `METADATA_CACHE_TTL` | `5m` | 静态元数据缓存 TTL |
| `flink.namespace` | `FLINK_NAMESPACE` | `paimon-gateway` | 创建/读取 Flink CR 的 namespace |
| `flink.runner-image` | `FLINK_RUNNER_IMAGE` | `paimon-query-runner:1.0.0` | 环境 overlay 必须替换为可拉取镜像 |
| `flink.runner-jar-uri` | `FLINK_RUNNER_JAR_URI` | `local:///opt/flink/usrlib/paimon-query-runner.jar` | Runner 镜像内 JAR URI |
| `flink.session-deployment-name` | `FLINK_SESSION_DEPLOYMENT_NAME` | `paimon-query-session` | Preview/运行态元数据 SessionDeployment |
| `flink.service-account` | `FLINK_SERVICE_ACCOUNT` | `flink` | 动态 Flink workload 的 ServiceAccount；清单使用 `flink-runtime` |
| `flink.recovery-enabled` | `FLINK_RECOVERY_ENABLED` | `true` | 是否注册状态恢复器 |
| `flink.recovery-batch-size` | `FLINK_RECOVERY_BATCH_SIZE` | `100` | 1–500 |
| `flink.recovery-interval-ms` | `FLINK_RECOVERY_INTERVAL_MS` | `30000` | 至少 1000 ms；也作为延期周期 |
| `query-dispatch.recovery-batch-size` | `QUERY_DISPATCH_RECOVERY_BATCH_SIZE` | `100` | 正整数；dispatch/cancel 恢复批次 |
| `query-dispatch.recovery-interval-ms` | `QUERY_DISPATCH_RECOVERY_INTERVAL_MS` | `30000` | dispatch/cancel 定时恢复间隔 |
| `runtime-descriptor.max-rows` | `RUNTIME_DESCRIPTOR_MAX_ROWS` | `1000` | Runner/Pekko PREVIEW 默认最大行数；不能超过服务端上限 |
| `runtime-descriptor.callback-url` | `RUNNER_CALLBACK_URL` | `http://localhost:8080/internal/query-events` | Runner 集群内 callback 地址 |
| `result-storage.base-uri` | `RESULT_STORAGE_BASE_URI` | `file:///results/` | 必须和 Pod 挂载路径一致 |
| `result-storage.claim-name` | `RESULT_STORAGE_CLAIM_NAME` | `paimon-query-results` | 动态 Flink Pod 使用的 RWX PVC |
| `result-access.lifetime` | `RESULT_ACCESS_LIFETIME` | `5m` | 结果记录/下载授权有效期，必须为正 |
| `result-access.signing-secret` | `RESULT_ACCESS_SIGNING_SECRET` | 本地开发占位值 | 部署时必须覆盖；下载 URL HMAC Secret |
| `result-access.download-base-uri` | `RESULT_DOWNLOAD_BASE_URI` | `http://localhost:8080/api/query-results/download` | 无 query/fragment 的绝对 URI |
| `management.endpoints.web.exposure.include` | `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE` | `health,info` | 不要扩大到敏感 Actuator endpoint |
| `management.endpoint.health.probes.enabled` | `MANAGEMENT_ENDPOINT_HEALTH_PROBES_ENABLED` | 未显式设置 | 容器/K8s 设置为 `true` |

`metadata.tenant-policies` 仍被配置对象绑定，但当前运行时 `MetadataService` 使用数据库 `TablePolicyService`；不要把该遗留字段当作策略来源，策略应通过 `/api/policies` 管理。

## PREVIEW 路由与 Pekko 生命周期

`gateway.execution.preview-backend` 和 `pekko.enabled` 是两个独立控制面：前者只决定新 PREVIEW attempt 的持久化后端，后者决定 Gateway 是否保留 Pekko 提交、取消、续租和恢复能力。不能用 feature flag 改写已提交 attempt 的 `execution_backend`。

| 阶段 | `preview-backend` | `pekko.enabled` | 语义 |
| --- | --- | --- | --- |
| 正常 Pekko | `pekko` | `true` | 新 PREVIEW 走 Pekko；已有 PEKKO 可执行、取消、恢复 |
| 回滚第一阶段 | `flink` | `true` | 新 PREVIEW 走 Flink；保留 PQS base URL/token、backend 和 recovery，让已有 PEKKO 收敛 |
| 回滚第二阶段 | `flink` | `false` | 只允许在活动 PEKKO 为 0 后使用；可再下线 PQS 和 token |
| 非法组合 | `pekko` | `false` | 启动配置失败，不能接受新 Pekko PREVIEW |

`pekko.enabled=false` 不是忽略历史工作的开关。若数据库还有 `execution_backend='PEKKO'` 且状态为 `SUBMITTED|RUNNING` 的 attempt，Gateway 必须 fail-fast，不能静默启动。

## Compose 环境

`infra/.env.example` 提供变量名。隔离本地 Compose 同时设置 `GATEWAY_PREVIEW_BACKEND=pekko` 和 `PEKKO_ENABLED=true`；前者会映射为 Spring 真正读取的 `GATEWAY_EXECUTION_PREVIEW_BACKEND`。`PEKKO_QUERY_SERVICE_TOKEN=task-10-compose-test-token` 只用于隔离本地验收，不能用于共享或生产环境。Compose 还要求 PostgreSQL/JWT/Job Token/结果签名/bootstrap 变量；修改后需重建或重启容器。

## Pekko Query Server 外部 HOCON 与 JAR

构建单一 assembly，并只通过 JAR 外配置启动：

```bash
(cd pekko-query-server && sbt -batch clean test assembly verifyAssemblyContents)
java -Dconfig.file=/srv/paimon-query/application-prod.conf \
  -jar pekko-query-server/target/scala-2.13/pekko-query-server-assembly-1.0.0.jar
```

`application-prod.conf` 最小示例：

```hocon
include classpath("application.conf")

paimon-query-server {
  internal-host = "0.0.0.0"
  internal-port = 8091
  service-token = ${?PEKKO_QUERY_SERVICE_TOKEN}
  max-request-bytes = 65536
  max-result-bytes = 2097152
  max-rows = 1000
  max-timeout-millis = 30000
  max-splits = 256
  max-parallelism = 4
  max-active-queries = 4
  e2e-read-hook {
    enabled = false
    confirmation = ""
    tenant-id = ""
    table = ""
    row-delay-millis = 0
    signal-directory = ""
  }
  catalogs.local {
    metastore = "filesystem"
    warehouse = "file:///srv/paimon-warehouse"
  }
}
```

配置文件必须为绝对路径，生产容器固定挂到 `/etc/paimon-query/application-prod.conf`。`include classpath("application.conf")` 保留 JAR 内的 Pekko blocking-dispatcher 默认值，外部块再覆盖环境参数；删除该 include 会使真实执行器初始化失败。服务只监听内部 8091；`/health/live` 与 `/health/ready` 不鉴权，POST/DELETE 必须使用 Bearer service token。catalog `options` 可承载对象存储参数，但 Secret 应由环境或 Secret mount 注入，不能写入镜像或仓库。

`e2e-read-hook` 不是生产调优参数，生产和 Kubernetes base 必须保持 `enabled=false`。它只供 `infra/e2e/pekko-preview.sh` 建立取消/故障的因果门槛：脚本同时提供精确 confirmation、隔离 test token、固定 `task-10-e2e/wide_records`、`file:///warehouse` fixture 和固定 5 秒节流；任一条件不匹配都会在服务启动时失败关闭。Compose 默认同样为 false，只有该脚本生成的临时环境文件显式开启。

## Web 配置

源码只读取构建期 `VITE_API_BASE_URL`。生产 Dockerfile 将其设为空字符串，浏览器使用同源 `/api`，由 Nginx 代理到 `gateway-api:8080`。若使用非同源 API，必须在构建前设置该值并同时解决 TLS/CORS；当前 Gateway 未提供面向任意跨域来源的 CORS 配置。

## Kubernetes Secret 与 ConfigMap

Kustomize base 的 `paimon-gateway-config` 只保存非敏感值。部署前必须由外部 Secret 管理器创建 `paimon-gateway-secrets`，键为：

- `postgres-password`
- `jwt-secret`
- `job-token-secret`
- `result-signing-secret`
- `bootstrap-password`
- `pekko-service-token`

Ingress 引用 `paimon-gateway-tls`。仓库不创建任何 Secret 对象；不要把 `kubectl create secret --from-literal` 的实际值写入 shell history，自动化环境应使用受控 Secret controller/CSI provider。

## 轮换语义

- JWT Secret 轮换会立即使旧访问 Token 失效；当前没有双密钥窗口，先安排重新登录。
- Job Token Secret 轮换会使正在运行的 Runner descriptor/callback 失败；应等待或取消在途作业，或接受失败后再轮换。
- 结果签名 Secret 轮换会使已签发下载 URL 失效；重新请求授权即可。
- 数据库密码轮换需要同步数据库和 Secret，再滚动重启 Gateway。
- Pekko service token 轮换必须同步 Gateway 与 Query Server；只要仍有活动 PEKKO attempt，就必须保持 `pekko.enabled=true` 且保留可用 token/base URL。两端 token 不一致会返回 401 并使查询 FAILED；只有活动 PEKKO 为 0 后，第二阶段回滚才可禁用 Pekko 并移除 token。
