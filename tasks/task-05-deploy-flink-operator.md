# Task 05：部署 Flink K8s Operator 并创建 Session Cluster

## 元信息

| 字段 | 值 |
|---|---|
| ID | 05 |
| 阶段 | 基础设施（第 0 层） |
| 依赖 | 无 |
| 对应设计章节 | 第 6.3 节（Flink Operator）、第 12 节（K8s 资源设计） |
| 预估耗时 | 6-8 小时（含镜像构建） |

## 目标

部署 Flink Kubernetes Operator，构建含 Paimon Connector 的 Flink Query 镜像，创建常驻 Session Cluster，验证能通过 FlinkSessionJob 查询 Paimon 表。

## 前置条件

- Kubernetes 集群已就绪
- Helm 3 已安装
- Docker 构建环境可用
- Paimon 表存储路径可达（HDFS/S3/OSS/MinIO）
- Gravitino 可选（此任务可独立于 Task 04）

## 执行步骤

### 1. 安装 Flink Kubernetes Operator

```bash
# 添加 Helm 仓库
helm repo add flink-operator-repo https://downloads.apache.org/flink/flink-kubernetes-operator-1.8.0/
helm repo update

# 安装 Operator（含 CRD）
helm install flink-kubernetes-operator flink-operator-repo/flink-kubernetes-operator \
  --namespace paimon-gateway \
  --set image.repository=apache/flink-kubernetes-operator \
  --set image.tag=1.8.0 \
  --set watchNamespaces=paimon-gateway
```

验证：

```bash
kubectl get pods -n paimon-gateway
# 应看到 flink-kubernetes-operator-xxx Running

kubectl get crd | grep flink
# 应看到 flinkdeployments.flink.apache.org 和 flinksessionjobs.flink.apache.org
```

### 2. 构建 flink-paimon-query 镜像

创建 `docker/flink-paimon-query/` 目录：

```
docker/
└── flink-paimon-query/
    ├── Dockerfile
    ├── flink-conf.yaml
    └── lib/
        └── (运行时下载的 jar)
```

#### Dockerfile

```dockerfile
FROM flink:1.20-scala_2.12-java17

# 版本变量
ENV PAIMON_VERSION=1.1.0
ENV FLINK_VERSION=1.20
ENV HADOOP_VERSION=3.3.6

# 创建用户 lib 目录
RUN mkdir -p /opt/flink/usrlib

# 下载 Paimon Flink Connector
RUN wget -P /opt/flink/lib/ \
  https://repo1.maven.org/maven2/org/apache/paimon/paimon-flink-1.20/${PAIMON_VERSION}/paimon-flink-1.20-${PAIMON_VERSION}.jar

# 下载 Hadoop AWS（S3 文件系统支持）
RUN wget -P /opt/flink/lib/ \
  https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar

# 下载 AWS SDK（S3A 需要）
RUN wget -P /opt/flink/lib/ \
  https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# 如果使用 MinIO 而非 AWS S3，需要添加 S3 path style 支持

# 复制 QueryRunner jar（先创建占位，后续 Task 12 替换真实 jar）
# COPY paimon-query-runner.jar /opt/flink/usrlib/paimon-query-runner.jar

# 复制自定义 Flink 配置
COPY flink-conf.yaml /opt/flink/conf/flink-conf.yaml

# 设置 entrypoint
ENTRYPOINT ["/docker-entrypoint.sh"]
CMD ["help"]
```

#### flink-conf.yaml

```yaml
# Flink 运行时配置
taskmanager.memory.process.size: 4096m
jobmanager.memory.process.size: 2048m
parallelism.default: 2
taskmanager.numberOfTaskSlots: 2
execution.runtime-mode: batch
table.exec.resource.default-parallelism: 2

# Checkpoint 配置（batch 模式不需要）
state.checkpoints.dir: file:///tmp/flink-checkpoints
state.savepoints.dir: file:///tmp/flink-savepoints
```

#### 构建并推送

```bash
cd /Users/xujiawei/magic/workbench/paimon-gateway/docker/flink-paimon-query
docker build -t your-registry/flink-paimon-query:1.0.0 .
docker push your-registry/flink-paimon-query:1.0.0
```

> 如果 QueryRunner jar 还未开发（Task 12），先用一个空 jar 或 hello-world jar 占位。

### 3. 创建常驻 Flink Session Cluster

```yaml
# flink-session-cluster.yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: paimon-query-session
  namespace: paimon-gateway
  labels:
    app: paimon-query
    cluster-type: session
spec:
  image: your-registry/flink-paimon-query:1.0.0
  flinkVersion: v1_20
  mode: native
  serviceAccount: flink
  flinkConfiguration:
    execution.runtime-mode: batch
    parallelism.default: "2"
    taskmanager.numberOfTaskSlots: "2"
    table.exec.resource.default-parallelism: "2"
    # Paimon 相关配置
    table.sql-dialect: default
  jobManager:
    resource:
      memory: "2048m"
      cpu: 1
  taskManager:
    replicas: 2
    resource:
      memory: "4096m"
      cpu: 2
```

```bash
kubectl apply -f flink-session-cluster.yaml -n paimon-gateway
```

验证：

```bash
kubectl get flinkdeployments -n paimon-gateway
# paimon-query-session  应为 Running 状态

kubectl get pods -n paimon-gateway | grep paimon-query-session
# 应看到 jobmanager 和 taskmanager pods
```

### 4. 创建 ServiceAccount 和 RBAC

```yaml
# flink-rbac.yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: flink
  namespace: paimon-gateway
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: flink-role
  namespace: paimon-gateway
rules:
  - apiGroups: ["", "apps", "batch"]
    resources: ["pods", "services", "configmaps", "deployments", "jobs"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: ["flink.apache.org"]
    resources: ["*"]
    verbs: ["*"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: flink-role-binding
  namespace: paimon-gateway
subjects:
  - kind: ServiceAccount
    name: flink
    namespace: paimon-gateway
roleRef:
  kind: Role
  name: flink-role
  apiGroup: rbac.authorization.k8s.io
```

### 5. 手动提交测试 FlinkSessionJob

创建一个简单的测试 Job 来验证 Session Cluster 能查询 Paimon：

```yaml
# test-session-job.yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkSessionJob
metadata:
  name: test-paimon-query
  namespace: paimon-gateway
  labels:
    app: paimon-query
    query-type: test
spec:
  deploymentName: paimon-query-session
  job:
    jarURI: local:///opt/flink/usrlib/paimon-query-runner.jar
    entryClass: com.company.paimon.gateway.runner.QueryRunner
    args:
      - --query-id=test-001
      - --query-type=preview
      - --sql-file=s3://paimon-query/sql/test-001.sql
      - --result-path=s3://paimon-query/result/test-001/
      - --result-format=json
      - --max-rows=100
      - --gravitino-url=http://gravitino-server:8090
      - --metalake=prod_lake
      - --catalog=paimon_catalog
    parallelism: 1
    upgradeMode: stateless
```

> 如果 QueryRunner 尚未开发，可以先用 Flink SQL Client 通过 kubectl exec 手动验证：

```bash
# 进入 JobManager Pod
kubectl exec -it deploy/paimon-query-session -n paimon-gateway -- bash

# 启动 Flink SQL Client
./bin/sql-client.sh

# 在 SQL Client 中执行
CREATE CATALOG paimon_catalog WITH (
  'type' = 'paimon',
  'warehouse' = 's3://your-bucket/paimon/warehouse'
);

USE CATALOG paimon_catalog;
USE `default`;
SHOW TABLES;
SELECT * FROM your_table LIMIT 10;
```

### 6. 确认 MinIO / S3 可达

Flink Job 需要写结果到对象存储，确保：

```bash
# 在 TaskManager Pod 中验证 S3 连通性
kubectl exec -it deploy/paimon-query-session -c taskmanager -n paimon-gateway -- bash

# 测试 S3 访问
curl -s http://minio:9000/minio/health/live
```

## 验收标准

1. ✅ `flink-kubernetes-operator` Pod 运行正常
2. ✅ `FlinkDeployment` 和 `FlinkSessionJob` CRD 已注册
3. ✅ `flink-paimon-query:1.0.0` 镜像构建成功并推送
4. ✅ `paimon-query-session` FlinkDeployment 状态为 Running
5. ✅ JobManager 和 TaskManager Pod 正常运行
6. ✅ 能通过 SQL Client 或手动 FlinkSessionJob 查询 Paimon 表数据
7. ✅ Flink 能访问 MinIO/S3（读 Paimon 数据 + 写结果文件）

## 注意事项

- Session Cluster 是常驻的，必须配置合适的资源请求和限制
- Paimon Flink Connector 版本必须与 Flink 版本兼容（参考 Paimon 官方兼容矩阵）
- 如果使用 HDFS 而非 S3，需要在镜像中添加 `hadoop-client` 依赖
- Session Cluster 的 TaskManager 数量决定 Preview 查询并发能力（参考第 27.1 节风险点）
- 确保 namespace `paimon-gateway` 中的 ServiceAccount 有足够权限创建 Pod
