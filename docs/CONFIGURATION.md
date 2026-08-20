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
  max-rows: 100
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
| `runtime-descriptor.max-rows` | `QUERY_MAX_ROWS` | `100` | Runner descriptor 默认最大行数；Preview SQL 另有 1000 硬上限 |
| `runtime-descriptor.callback-url` | `RUNNER_CALLBACK_URL` | `http://localhost:8080/internal/query-events` | Runner 集群内 callback 地址 |
| `result-storage.base-uri` | `RESULT_STORAGE_BASE_URI` | `file:///results/` | 必须和 Pod 挂载路径一致 |
| `result-storage.claim-name` | `RESULT_STORAGE_CLAIM_NAME` | `paimon-query-results` | 动态 Flink Pod 使用的 RWX PVC |
| `result-access.lifetime` | `RESULT_ACCESS_LIFETIME` | `5m` | 结果记录/下载授权有效期，必须为正 |
| `result-access.signing-secret` | `RESULT_ACCESS_SIGNING_SECRET` | 本地开发占位值 | 部署时必须覆盖；下载 URL HMAC Secret |
| `result-access.download-base-uri` | `RESULT_DOWNLOAD_BASE_URI` | `http://localhost:8080/api/query-results/download` | 无 query/fragment 的绝对 URI |
| `management.endpoints.web.exposure.include` | `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE` | `health,info` | 不要扩大到敏感 Actuator endpoint |
| `management.endpoint.health.probes.enabled` | `MANAGEMENT_ENDPOINT_HEALTH_PROBES_ENABLED` | 未显式设置 | 容器/K8s 设置为 `true` |

`metadata.tenant-policies` 仍被配置对象绑定，但当前运行时 `MetadataService` 使用数据库 `TablePolicyService`；不要把该遗留字段当作策略来源，策略应通过 `/api/policies` 管理。

## Compose 环境

`infra/.env.example` 提供变量名，不含可用 Secret。Compose 还要求 `POSTGRES_DB`、`POSTGRES_USER`、`POSTGRES_PASSWORD`，并接受 `WEB_PORT`（默认 8080）。它固定注入上述 Gateway 环境变量；修改 Compose 配置后需重建/重启容器。

## Web 配置

源码只读取构建期 `VITE_API_BASE_URL`。生产 Dockerfile 将其设为空字符串，浏览器使用同源 `/api`，由 Nginx 代理到 `gateway-api:8080`。若使用非同源 API，必须在构建前设置该值并同时解决 TLS/CORS；当前 Gateway 未提供面向任意跨域来源的 CORS 配置。

## Kubernetes Secret 与 ConfigMap

Kustomize base 的 `paimon-gateway-config` 只保存非敏感值。部署前必须由外部 Secret 管理器创建 `paimon-gateway-secrets`，键为：

- `postgres-password`
- `jwt-secret`
- `job-token-secret`
- `result-signing-secret`
- `bootstrap-password`

Ingress 引用 `paimon-gateway-tls`。仓库不创建任何 Secret 对象；不要把 `kubectl create secret --from-literal` 的实际值写入 shell history，自动化环境应使用受控 Secret controller/CSI provider。

## 轮换语义

- JWT Secret 轮换会立即使旧访问 Token 失效；当前没有双密钥窗口，先安排重新登录。
- Job Token Secret 轮换会使正在运行的 Runner descriptor/callback 失败；应等待或取消在途作业，或接受失败后再轮换。
- 结果签名 Secret 轮换会使已签发下载 URL 失效；重新请求授权即可。
- 数据库密码轮换需要同步数据库和 Secret，再滚动重启 Gateway。
