# Task 04：部署 Gravitino 并注册 Paimon Catalog

## 元信息

| 字段 | 值 |
|---|---|
| ID | 04 |
| 阶段 | 基础设施（第 0 层） |
| 依赖 | 无 |
| 对应设计章节 | 第 6.1 节（Gravitino 组件分工）、第 1 节（项目背景） |
| 预估耗时 | 4-8 小时（含调试） |

## 目标

在 Kubernetes 集群中部署 Gravitino Server 1.2.0，注册 Paimon Catalog（支持 Filesystem/JDBC/Hive），验证通过 REST API 能查询到 Metalake / Catalog / Schema / Table 元数据。

## 前置条件

- 可用的 Kubernetes 集群
- kubectl 已配置
- Paimon 表已存在于底层存储（HDFS/S3/OSS/MinIO）
- 知道 Paimon warehouse 路径

## 执行步骤

### 1. 准备 Gravitino Docker 镜像

```bash
# 使用官方镜像
docker pull apache/gravitino:1.2.0

# 或自行构建（如需自定义配置）
# docker build -t your-registry/gravitino:1.2.0 .
```

### 2. 创建 K8s Namespace

```yaml
# namespace.yaml
apiVersion: v1
kind: Namespace
metadata:
  name: paimon-gateway
```

```bash
kubectl apply -f namespace.yaml
```

### 3. 编写 Gravitino 部署 YAML

```yaml
# gravitino-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: gravitino-server
  namespace: paimon-gateway
spec:
  replicas: 1
  selector:
    matchLabels:
      app: gravitino-server
  template:
    metadata:
      labels:
        app: gravitino-server
    spec:
      containers:
        - name: gravitino
          image: apache/gravitino:1.2.0
          ports:
            - containerPort: 8090
              name: http
          env:
            - name: GRAVITINO_HOME
              value: /opt/gravitino
            - name: JAVA_OPTS
              value: "-Xmx2g"
          volumeMounts:
            - name: gravitino-config
              mountPath: /opt/gravitino/conf
          readinessProbe:
            httpGet:
              path: /api/version
              port: 8090
            initialDelaySeconds: 10
            periodSeconds: 5
          livenessProbe:
            httpGet:
              path: /api/version
              port: 8090
            initialDelaySeconds: 30
            periodSeconds: 10
          resources:
            requests:
              memory: "2Gi"
              cpu: "1"
            limits:
              memory: "4Gi"
              cpu: "2"
      volumes:
        - name: gravitino-config
          configMap:
            name: gravitino-config
---
apiVersion: v1
kind: Service
metadata:
  name: gravitino-server
  namespace: paimon-gateway
spec:
  selector:
    app: gravitino-server
  ports:
    - port: 8090
      targetPort: 8090
      name: http
  type: ClusterIP
```

### 4. 编写 Gravitino 配置 ConfigMap

```yaml
# gravitino-configmap.yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: gravitino-config
  namespace: paimon-gateway
data:
  gravitino.conf: |
    # Gravitino Server 配置
    gravitino.server.webServer.host = 0.0.0.0
    gravitino.server.webServer.port = 8090
    gravitino.entity.store = relational
    gravitino.entity.store.relational = JDBC
    gravitino.entity.store.relational.jdbcUrl = jdbc:postgresql://${DB_HOST}:5432/gravitino
    gravitino.entity.store.relational.jdbcDriver = org.postgresql.Driver
    gravitino.entity.store.relational.jdbcUser = ${DB_USER}
    gravitino.entity.store.relational.jdbcPassword = ${DB_PASS}
```

> 注意：如果 MVP 阶段不想依赖外部数据库，可以使用 `gravitino.entity.store = simple`（内存存储，重启丢失）来快速验证。

### 5. 创建 Paimon Catalog

通过 Gravitino REST API 创建 Metalake 和 Catalog：

#### 5.1 创建 Metalake

```bash
curl -X POST http://<gravitino-url>:8090/api/metalakes \
  -H "Content-Type: application/json" \
  -d '{
    "name": "prod_lake",
    "comment": "Production lake for Paimon tables"
  }'
```

#### 5.2 创建 Paimon Catalog（Filesystem 模式）

```bash
curl -X POST http://<gravitino-url>: 8090/api/metalakes/prod_lake/catalogs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "paimon_catalog",
    "type": "RELATIONAL",
    "provider": "lakehouse-paimon",
    "comment": "Paimon catalog with filesystem backend",
    "properties": {
      "catalog-backend": "filesystem",
      "warehouse": "s3://your-bucket/paimon/warehouse",
      "s3.endpoint": "http://minio:9000",
      "s3.access-key": "minioadmin",
      "s3.secret-key": "minioadmin",
      "s3.path-style-access": "true"
    }
  }'
```

> 如果使用 Hive Catalog 或 JDBC Catalog，修改 `catalog-backend` 和对应属性。

#### 5.3 创建 Schema（Database）

```bash
curl -X POST http://<gravitino-url>:8090/api/metalakes/prod_lake/catalogs/paimon_catalog/schemas \
  -H "Content-Type: application/json" \
  -d '{
    "name": "default"
  }'
```

### 6. 验证元数据查询

依次验证以下 API 能返回正确数据：

```bash
# 1. 查询 Metalake
curl http://<gravitino-url>:8090/api/metalakes/prod_lake

# 2. 查询 Catalog 列表
curl http://<gravitino-url>:8090/api/metalakes/prod_lake/catalogs

# 3. 查询 Schema 列表
curl http://<gravitino-url>:8090/api/metalakes/prod_lake/catalogs/paimon_catalog/schemas

# 4. 查询 Table 列表
curl http://<gravitino-url>:8090/api/metalakes/prod_lake/catalogs/paimon_catalog/schemas/default/tables

# 5. 查询 Table 详情（含 Column）
curl http://<gravitino-url>:8090/api/metalakes/prod_lake/catalogs/paimon_catalog/schemas/default/tables/{table_name}

# 6. 查询 Table Properties
curl http://<gravitino-url>:8090/api/metalakes/prod_lake/catalogs/paimon_catalog/schemas/default/tables/{table_name}?details=true
```

### 7. 记录配置信息

验证通过后，记录以下信息供后续任务使用：

```yaml
# 供 Task 07 / Task 12 使用
gravitino:
  url: http://gravitino-server.paimon-gateway.svc:8090
  metalake: prod_lake
  catalog: paimon_catalog
  default-schema: default
```

## 验收标准

1. ✅ Gravitino Pod 处于 Running 状态，Readiness Probe 通过
2. ✅ `GET /api/version` 返回版本号 1.2.0
3. ✅ Metalake `prod_lake` 创建成功
4. ✅ Catalog `paimon_catalog` 创建成功，Provider 为 `lakehouse-paimon`
5. ✅ 能查询到至少一个 Schema
6. ✅ 能查询到至少一个 Table 的 Schema（列信息）
7. ✅ Paimon warehouse 路径配置正确（Gravitino 能读到 Paimon 表元数据）

## 注意事项

- Gravitino 1.2.0 的 REST API 路径格式：`/api/metalakes/{metalake}/catalogs/{catalog}/schemas/{schema}/tables/{table}`
- 如果 Paimon 使用 Hive Metastore，Catalog Properties 需要配置 `hive.uris` 等
- Gateway 后续通过 Gravitino Java Client（`GravitinoClient`）或 REST API 访问元数据
- 确保 Gravitino 与 Paimon 使用相同的 Catalog 配置（warehouse 路径等），这是方案第 27.4 节强调的风险点
