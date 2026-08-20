# Paimon Gateway

Paimon Gateway 是一个面向 Apache Paimon 的安全查询控制面：Spring Boot Gateway 负责身份、租户隔离、SQL 风控、策略、任务状态、结果签名与审计；Flink QueryRunner 执行 Preview、Export 和运行态元数据查询；Vue 3 Web 提供操作台。

当前仓库已交付可重复的本地自动化、容器构建文件和 Kubernetes Kustomize base，但尚未在真实 PostgreSQL 多副本、Kubernetes/Flink Operator、RWX、CNI/Ingress/TLS 和镜像仓库环境完成验收，因此状态是 `external_blocked`，不是“已部署”或“生产就绪”。

## 组件与版本

| 组件 | 实现 |
| --- | --- |
| Gateway | Java 17、Spring Boot 3.2.5、Flyway、PostgreSQL、Fabric8 Kubernetes Client |
| QueryRunner | Java 17、Flink 1.19.1、Paimon 1.2.0 |
| Web | Node.js 22、Vue 3、Vite、TypeScript、Nginx 8080 |
| 元数据 | Gravitino 1.2.0，默认端口 8090 |
| 部署 | Docker Compose（仅控制面 smoke）、Kustomize、Flink Kubernetes Operator |

## 快速验证

先安装 Java 17、Maven、Node.js 22、npm、Docker Compose、kubectl/Kustomize 和 `rg`。确定性本地验收不会创建 Docker 或 Kubernetes 资源：

```bash
infra/e2e/full-stack-smoke.sh
```

它会执行 Gateway 194 项、Runner 10 项、Web 111 项测试，额外执行 1 项纵向验收、Web 构建与生产依赖审计、部署静态检查和 Live E2E 负向门禁。测试数量是 2026-08-20 验收基线；新增测试后以命令实际输出为准。

也可以分别构建：

```bash
mvn -f gateway-api/pom.xml clean verify
mvn -f query-runner/pom.xml clean verify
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

## 本地控制面 smoke

复制并填写不入库的环境文件，然后启动 Compose：

```bash
cp infra/.env.example infra/.env
docker compose --env-file infra/.env -f infra/docker-compose.yml config
docker compose --env-file infra/.env -f infra/docker-compose.yml up --build
```

访问 `http://localhost:8080`。Compose 只验证 Web、Gateway、PostgreSQL 和 Gravitino 控制面；它不能执行查询，因为 Gateway 仍会向 Kubernetes 创建 Flink CR，而 Compose 命名卷也不是 Kubernetes RWX 卷。

## 文档入口

- [文档索引](docs/README.md)
- [目标架构与数据流](docs/design/02-target-architecture.md)
- [API 契约](docs/API.md)
- [配置手册](docs/CONFIGURATION.md)
- [部署手册](docs/DEPLOYMENT.md)
- [运维与排障](docs/OPERATIONS.md)
- [自动化验收报告](docs/reports/2026-08-20-full-project-acceptance.md)

真实环境执行入口 `infra/e2e/preview-export-cancel.sh` 会产生查询和 Flink CR；仅允许在明确的非生产 context/namespace、精确确认且 `LIVE_E2E=true` 时运行。不要把 `/internal/**` 暴露给浏览器或公网。
