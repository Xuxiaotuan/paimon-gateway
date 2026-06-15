# Task 01：搭建后端项目工程结构（11个子模块）

## 元信息

| 字段 | 值 |
|---|---|
| ID | 01 |
| 阶段 | 基础设施（第 0 层） |
| 依赖 | 无 |
| 对应设计章节 | 第 10 节（后端技术栈）、第 10.1 节（后端模块结构） |
| 预估耗时 | 4-6 小时 |

## 目标

初始化一个多模块 Maven 工程 `paimon-safe-query-gateway`，包含 11 个子模块，统一依赖管理，可编译通过。

## 技术栈

- Java 17
- Spring Boot 3.2.x
- Spring Security
- MyBatis Plus 3.5.x
- PostgreSQL / MySQL（驱动均引入）
- Redis（Spring Data Redis）
- Fabric8 Kubernetes Client 6.x
- JSqlParser 4.x / Apache Calcite 1.37.x
- MinIO Java SDK 8.x
- Gravitino Java Client 1.2.0
- OpenAPI / Swagger（springdoc-openapi）

## 执行步骤

### 1. 创建 Maven 父工程

在项目根目录 `/Users/xujiawei/magic/workbench/paimon-gateway/` 下创建：

```
paimon-safe-query-gateway/
├── pom.xml                    ← 父 POM（packaging=pom）
├── gateway-api/
├── gateway-auth/
├── gateway-metadata/
├── gateway-sql/
├── gateway-policy/
├── gateway-flink/
├── gateway-job/
├── gateway-result/
├── gateway-audit/
├── gateway-common/
└── query-runner/
```

父 POM 关键配置：

```xml
<groupId>com.company.paimon</groupId>
<artifactId>paimon-safe-query-gateway</artifactId>
<version>1.0.0-SNAPSHOT</version>
<packaging>pom</packaging>

<parent>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-parent</artifactId>
    <version>3.2.5</version>
</parent>

<properties>
    <java.version>17</java.version>
    <gravitino.version>1.2.0</gravitino.version>
    <fabric8.version>6.13.1</fabric8.version>
    <jsqlparser.version>4.9</jsqlparser.version>
    <calcite.version>1.37.0</calcite.version>
    <minio.version>8.5.10</minio.version>
    <mybatis-plus.version>3.5.6</mybatis-plus.version>
    <springdoc.version>2.5.0</springdoc.version>
    <jjwt.version>0.12.5</jjwt.version>
</properties>
```

### 2. 在父 POM 的 `<dependencyManagement>` 中统一管理所有第三方依赖版本

必须包含以下依赖（均指定版本号，子模块只引用不写版本）：

- spring-boot-starter-web
- spring-boot-starter-security
- spring-boot-starter-data-redis
- spring-boot-starter-validation
- spring-boot-starter-actuator
- mybatis-plus-spring-boot3-starter
- postgresql driver
- mysql-connector-j
- fabric8 kubernetes-client
- jsqlparser
- calcite-core（可选，复杂 SQL 分析用）
- minio
- gravitino-client-java（如 Maven Central 无此包，使用 REST Client 替代）
- springdoc-openapi-starter-webmvc-ui
- jjwt-api / jjwt-impl / jjwt-jackson
- lombok
- mapstruct + mapstruct-processor

### 3. 创建各子模块

每个子模块需要：
1. 创建目录（含 `src/main/java/com/company/paimon/gateway/{module}/` 和 `src/main/resources/`）
2. 创建 `pom.xml`，声明 parent 和自身需要的依赖

各模块职责与依赖关系：

#### gateway-common（无依赖，被所有模块引用）

```
src/main/java/com/company/paimon/gateway/common/
├── enums/
│   ├── QueryType.java           // PREVIEW, EXPORT, METADATA, RUNTIME_METADATA
│   ├── QueryStatus.java         // CREATED, ANALYZING, REJECTED, SUBMITTED, RUNNING, FINISHED, FAILED, CANCELLED, TIMEOUT, CLEANED
│   ├── RouteType.java           // GRAVITINO, SESSION_JOB, APPLICATION_JOB
│   ├── RiskLevel.java           // LOW, MEDIUM, HIGH, REJECTED
│   └── ResultFormat.java        // JSON, CSV, PARQUET
├── exception/
│   ├── BusinessException.java
│   ├── SqlRejectedException.java
│   ├── QueryNotFoundException.java
│   └── GlobalExceptionHandler.java
├── response/
│   ├── ApiResponse.java         // { code, message, data }
│   └── PageResponse.java        // { total, page, size, data }
└── utils/
    ├── JsonUtils.java
    ├── SqlDigestUtils.java      // SQL 摘要（用于审计）
    └── S3PathUtils.java         // S3/MinIO 路径工具
```

依赖：lombok, jackson, validation-api

#### gateway-auth

```
src/main/java/com/company/paimon/gateway/auth/
├── UserContext.java              // ThreadLocal 存储当前用户
├── TenantContext.java            // ThreadLocal 存储当前租户
├── AuthFilter.java               // OncePerRequestFilter，解析 JWT
├── PermissionService.java        // 权限校验
├── JwtTokenProvider.java         // JWT 签发/校验
├── config/
│   └── SecurityConfig.java       // Spring Security 配置
└── controller/
    └── AuthController.java       // POST /api/auth/login, GET /api/auth/me, POST /api/auth/logout
```

依赖：gateway-common, spring-boot-starter-security, jjwt

#### gateway-metadata

```
src/main/java/com/company/paimon/gateway/metadata/
├── GravitinoMetadataService.java   // 封装 Gravitino REST Client
├── PaimonSystemMetadataService.java // Paimon 系统表查询（预留，实际走 Flink）
├── MetadataCacheService.java       // Redis/Caffeine 缓存
├── MetadataAssembler.java          // 组装前端需要的结构
├── controller/
│   └── MetadataController.java     // 5 个元数据 API
└── dto/
    ├── MetalakeVO.java
    ├── CatalogVO.java
    ├── SchemaVO.java
    ├── TableVO.java
    └── ColumnVO.java
```

依赖：gateway-common, gateway-auth, spring-boot-starter-data-redis, caffeine

#### gateway-sql

```
src/main/java/com/company/paimon/gateway/sql/
├── SqlParserService.java           // JSqlParser 解析 SQL AST
├── SqlRiskAnalyzer.java            // 风险分析
├── SqlRewriter.java                // SQL 改写（补 LIMIT、补分区条件）
├── SqlTableExtractor.java          // 提取表名
├── PartitionFilterChecker.java     // 分区条件校验
├── model/
│   ├── SqlAnalysisResult.java      // 分析结果
│   └── SqlRiskItem.java            // 风险项
└── rule/
    ├── SqlRuleEngine.java          // 规则引擎
    ├── GeneralRule.java            // 通用规则
    ├── PreviewRule.java            // Preview 规则
    └── ExportRule.java             // Export 规则
```

依赖：gateway-common, gateway-policy, jsqlparser, calcite-core

#### gateway-policy

```
src/main/java/com/company/paimon/gateway/policy/
├── TablePolicyService.java         // 表级策略 CRUD
├── UserQueryLimitService.java      // 用户并发限制
├── RoutePolicyService.java         // 路由策略
├── RiskRuleService.java            // 风险规则
├── entity/
│   ├── TablePolicyEntity.java      // 对应 query_table_policy 表
│   └── QueryLimitCounterEntity.java
├── mapper/
│   ├── TablePolicyMapper.java
│   └── QueryLimitCounterMapper.java
└── controller/
    └── PolicyController.java       // 策略 CRUD API
```

依赖：gateway-common, mybatis-plus

#### gateway-flink

```
src/main/java/com/company/paimon/gateway/flink/
├── FlinkSessionJobBuilder.java     // 构建 FlinkSessionJob CR YAML
├── FlinkDeploymentBuilder.java     // 构建 FlinkDeployment CR YAML
├── FlinkK8sClientService.java      // Fabric8 操作 K8s CR
├── FlinkStatusWatcher.java         // Watch CR 状态变化
├── FlinkCleanupService.java        // 清理过期 CR
├── model/
│   ├── FlinkJobSpec.java           // Job 参数规格
│   └── FlinkJobStatus.java         // Job 状态
└── config/
    └── FlinkConfig.java            // Flink 相关配置（镜像、Session Cluster 名等）
```

依赖：gateway-common, fabric8 kubernetes-client

#### gateway-job

```
src/main/java/com/company/paimon/gateway/job/
├── QueryJobService.java            // 任务 CRUD
├── QuerySubmitService.java         // 提交查询（核心：SQL 风控 → 写 SQL 文件 → 创建 K8s CR → 更新状态）
├── QueryCancelService.java         // 取消任务
├── QueryStatusService.java         // 查询状态
├── QueryRetryService.java          // 重试
├── entity/
│   └── QueryJobEntity.java         // 对应 query_job 表
├── mapper/
│   └── QueryJobMapper.java
├── controller/
│   └── InternalCallbackController.java  // POST /internal/query/callback
└── dto/
    ├── QuerySubmitRequest.java
    ├── QueryJobVO.java
    └── CallbackRequest.java
```

依赖：gateway-common, gateway-sql, gateway-flink, gateway-result, gateway-audit

#### gateway-result

```
src/main/java/com/company/paimon/gateway/result/
├── ResultPathService.java          // 生成结果文件路径
├── ResultReaderService.java        // 读取 JSON/CSV 小结果
├── ResultDownloadService.java      // 生成下载链接（presigned URL）
├── ResultCleanupService.java       // 清理过期结果（默认 7 天）
├── entity/
│   └── ResultFileEntity.java       // 对应 result_file 表
├── mapper/
│   └── ResultFileMapper.java
└── config/
    └── MinioConfig.java            // MinIO 连接配置
```

依赖：gateway-common, minio SDK

#### gateway-audit

```
src/main/java/com/company/paimon/gateway/audit/
├── QueryAuditService.java          // 审计日志写入
├── AuditEventPublisher.java        // 事件发布（Spring Event）
├── AuditEventListener.java         // 事件监听
├── entity/
│   └── QueryAuditEntity.java       // 对应 query_audit 表
├── mapper/
│   └── QueryAuditMapper.java
└── controller/
    └── AuditController.java        // 审计查询 API
```

依赖：gateway-common, mybatis-plus

#### gateway-api（Spring Boot 启动模块）

```
src/main/java/com/company/paimon/gateway/
├── PaimonGatewayApplication.java   // @SpringBootApplication
├── controller/
│   ├── MetadataController.java     // 或从 gateway-metadata 引入
│   ├── QueryController.java        // 核心查询 API
│   ├── PaimonController.java       // Paimon 运行态元数据 API
│   ├── PolicyController.java       // 策略 API
│   └── AuditController.java        // 审计 API
└── config/
    └── WebConfig.java              // CORS、拦截器注册
src/main/resources/
├── application.yml
├── application-dev.yml
└── application-prod.yml
```

依赖：所有其他 gateway-* 模块

#### query-runner（独立 Flink Job jar）

```
src/main/java/com/company/paimon/gateway/runner/
├── QueryRunner.java                // main 方法入口，解析参数
├── GravitinoCatalogLoader.java     // 从 Gravitino 拉取 Catalog 配置
├── PaimonCatalogRegistrar.java     // 注册 Paimon Catalog 到 Flink
├── PreviewResultWriter.java        // 结果写 JSON
├── ExportResultWriter.java         // 结果写 Parquet/CSV
├── GatewayCallbackClient.java      // HTTP 回调 Gateway
└── model/
    └── RunnerParams.java           // 参数封装
```

注意：此模块**不依赖 Spring Boot**，是一个纯 Java main class，打 fat jar。
依赖：flink-table-api-java-bridge, paimon-flink-connector, gravitino-client, hadoop-aws/minio SDK, httpclient5

### 4. 创建 application.yml 骨架

`gateway-api/src/main/resources/application.yml`：

```yaml
server:
  port: 8080
  servlet:
    context-path: /

spring:
  datasource:
    url: jdbc:postgresql://${DB_HOST:localhost}:${DB_PORT:5432}/${DB_NAME:paimon_gateway}
    username: ${DB_USER:postgres}
    password: ${DB_PASS:postgres}
  data:
    redis:
      host: ${REDIS_HOST:localhost}
      port: ${REDIS_PORT:6379}

# Gravitino
gravitino:
  url: ${GRAVITINO_URL:http://localhost:8090}
  metalake: ${GRAVITINO_METALAKE:prod_lake}

# MinIO
minio:
  endpoint: ${MINIO_ENDPOINT:http://localhost:9000}
  access-key: ${MINIO_ACCESS_KEY:minioadmin}
  secret-key: ${MINIO_SECRET_KEY:minioadmin}
  bucket: ${MINIO_BUCKET:paimon-query}

# Flink
flink:
  namespace: ${FLINK_NAMESPACE:paimon-gateway}
  session-cluster: ${FLINK_SESSION:paimon-query-session}
  query-image: ${FLINK_IMAGE:your-registry/flink-paimon-query:1.0.0}
  query-runner-jar: local:///opt/flink/usrlib/paimon-query-runner.jar

# JWT
jwt:
  secret: ${JWT_SECRET:your-256-bit-secret-key-change-in-production}
  expiration: ${JWT_EXPIRATION:86400000}

# MyBatis Plus
mybatis-plus:
  mapper-locations: classpath*:mapper/**/*.xml
  global-config:
    db-config:
      id-type: ASSIGN_ID
      logic-delete-field: deleted
      logic-delete-value: 1
      logic-not-delete-value: 0
```

### 5. 验证编译

在项目根目录执行：

```bash
cd /Users/xujiawei/magic/workbench/paimon-gateway
mvn clean compile -DskipTests
```

确保所有模块编译通过，无报错。

## 验收标准

1. ✅ 项目根目录有父 POM，11 个子模块均在 `<modules>` 中声明
2. ✅ 每个子模块有独立 `pom.xml`，依赖声明正确（无硬编码版本号）
3. ✅ 所有 Java 包结构已创建（不需要写具体实现，但至少有目录和核心类的空壳）
4. ✅ `mvn clean compile -DskipTests` 编译通过
5. ✅ `application.yml` 骨架文件存在，配置项齐全
6. ✅ query-runner 模块的 Manifest 指定 Main-Class

## 注意事项

- query-runner 模块不使用 Spring Boot parent，使用 `maven-shade-plugin` 打 fat jar
- 如果 Gravitino Java Client 不在 Maven Central，改用 `gravitino-rest-client` 或 `okhttp` 直接调 REST API
- gateway-api 模块是唯一起 `main` 方法的 Spring Boot 应用
- 所有 Entity 使用 MyBatis Plus 注解（`@TableName`, `@TableId`）
- 统一使用 Lombok `@Data`, `@Builder`, `@NoArgsConstructor`, `@AllArgsConstructor`
