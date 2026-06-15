# Task 22：容器化构建与 Kubernetes 全链路部署

## 元信息

| 字段 | 值 |
|---|---|
| ID | 22 |
| 阶段 | 部署（第 5 层） |
| 依赖 | Task 01（后端工程）、Task 02（前端工程）、Task 12（QueryRunner）、Task 14（API 控制层） |
| 对应设计章节 | 第 23 节（部署架构）、第 24 节（镜像设计） |
| 预估耗时 | 8-10 小时 |

## 目标

完成 3 个 Docker 镜像的构建，编写 K8s 部署 YAML，实现全链路容器化部署到 `paimon-gateway` namespace。

## 架构总览

```
paimon-gateway namespace:
├── gravitino-server (Deployment + Service)         ← Task 04 已部署
├── paimon-gateway-api (Deployment + Service)       ← 本任务
├── paimon-gateway-web (Deployment + Service + Ingress) ← 本任务
├── flink-kubernetes-operator (Helm)               ← Task 05 已部署
├── paimon-query-session (FlinkDeployment)          ← Task 05 已部署
├── mysql/postgresql (Deployment + PVC)             ← 本任务
├── redis (Deployment)                              ← 本任务
└── minio (Deployment + PVC)                        ← 本任务
```

## 执行步骤

### 1. 构建 Gateway API 镜像

`docker/gateway-api/Dockerfile`

```dockerfile
FROM eclipse-temurin:17-jre-alpine

WORKDIR /app

# 复制 Spring Boot fat jar
COPY gateway-api/target/gateway-api-1.0.0-SNAPSHOT.jar app.jar

# JVM 参数
ENV JAVA_OPTS="-Xms512m -Xmx2g -XX:+UseG1GC"

# 时区
ENV TZ=Asia/Shanghai
RUN apk add --no-cache tzdata && cp /usr/share/zoneinfo/$TZ /etc/localtime

EXPOSE 8080

ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar app.jar"]
```

构建：

```bash
cd /Users/xujiawei/magic/workbench/paimon-gateway

# 后端打包
mvn clean package -DskipTests

# 构建镜像
docker build -t your-registry/paimon-gateway-api:1.0.0 -f docker/gateway-api/Dockerfile .
docker push your-registry/paimon-gateway-api:1.0.0
```

### 2. 构建 Gateway Web 镜像

`docker/gateway-web/Dockerfile`

```dockerfile
# Stage 1: 构建
FROM node:20-alpine AS builder
WORKDIR /app
COPY gateway-web/package*.json ./
RUN npm ci
COPY gateway-web/ .
RUN npm run build

# Stage 2: Nginx 运行
FROM nginx:1.25-alpine

# 复制构建产物
COPY --from=builder /app/dist /usr/share/nginx/html

# Nginx 配置
COPY docker/gateway-web/nginx.conf /etc/nginx/conf.d/default.conf

EXPOSE 80

CMD ["nginx", "-g", "daemon off;"]
```

`docker/gateway-web/nginx.conf`

```nginx
server {
    listen 80;
    server_name _;
    root /usr/share/nginx/html;
    index index.html;

    # Vue Router history 模式
    location / {
        try_files $uri $uri/ /index.html;
    }

    # API 反向代理
    location /api/ {
        proxy_pass http://paimon-gateway-api:8080/api/;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_read_timeout 300s;
    }

    # 内部回调 API（不走前端）
    location /internal/ {
        proxy_pass http://paimon-gateway-api:8080/internal/;
    }

    # 静态资源缓存
    location ~* \.(js|css|png|jpg|jpeg|gif|ico|svg|woff|woff2)$ {
        expires 7d;
        add_header Cache-Control "public, immutable";
    }

    # Gzip
    gzip on;
    gzip_types text/plain text/css application/json application/javascript text/xml;
    gzip_min_length 1000;
}
```

构建：

```bash
docker build -t your-registry/paimon-gateway-web:1.0.0 -f docker/gateway-web/Dockerfile .
docker push your-registry/paimon-gateway-web:1.0.0
```

### 3. 更新 Flink Query 镜像（集成 QueryRunner）

```bash
# 确保 QueryRunner jar 存在
cp query-runner/target/paimon-query-runner.jar docker/flink-paimon-query/lib/

# 重新构建
cd docker/flink-paimon-query
docker build -t your-registry/flink-paimon-query:1.0.0 .
docker push your-registry/flink-paimon-query:1.0.0
```

### 4. 编写 K8s 部署 YAML

`k8s/` 目录结构：

```
k8s/
├── namespace.yaml
├── configmap.yaml
├── gateway-api.yaml
├── gateway-web.yaml
├── postgresql.yaml
├── redis.yaml
├── minio.yaml
└── ingress.yaml
```

#### 4.1 gateway-api.yaml

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: paimon-gateway-api
  namespace: paimon-gateway
spec:
  replicas: 2
  selector:
    matchLabels:
      app: paimon-gateway-api
  template:
    metadata:
      labels:
        app: paimon-gateway-api
    spec:
      containers:
        - name: api
          image: your-registry/paimon-gateway-api:1.0.0
          ports:
            - containerPort: 8080
          envFrom:
            - configMapRef:
                name: paimon-gateway-config
          readinessProbe:
            httpGet:
              path: /actuator/health
              port: 8080
            initialDelaySeconds: 15
            periodSeconds: 5
          livenessProbe:
            httpGet:
              path: /actuator/health
              port: 8080
            initialDelaySeconds: 30
            periodSeconds: 10
          resources:
            requests:
              memory: "1Gi"
              cpu: "500m"
            limits:
              memory: "2Gi"
              cpu: "2"
---
apiVersion: v1
kind: Service
metadata:
  name: paimon-gateway-api
  namespace: paimon-gateway
spec:
  selector:
    app: paimon-gateway-api
  ports:
    - port: 8080
      targetPort: 8080
```

#### 4.2 gateway-web.yaml

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: paimon-gateway-web
  namespace: paimon-gateway
spec:
  replicas: 2
  selector:
    matchLabels:
      app: paimon-gateway-web
  template:
    metadata:
      labels:
        app: paimon-gateway-web
    spec:
      containers:
        - name: web
          image: your-registry/paimon-gateway-web:1.0.0
          ports:
            - containerPort: 80
          resources:
            requests:
              memory: "128Mi"
              cpu: "100m"
            limits:
              memory: "256Mi"
              cpu: "500m"
---
apiVersion: v1
kind: Service
metadata:
  name: paimon-gateway-web
  namespace: paimon-gateway
spec:
  selector:
    app: paimon-gateway-web
  ports:
    - port: 80
      targetPort: 80
```

#### 4.3 Ingress

```yaml
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: paimon-gateway-ingress
  namespace: paimon-gateway
  annotations:
    nginx.ingress.kubernetes.io/proxy-body-size: "50m"
    nginx.ingress.kubernetes.io/proxy-read-timeout: "300"
spec:
  rules:
    - host: paimon-gateway.your-domain.com
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: paimon-gateway-web
                port:
                  number: 80
```

#### 4.4 configmap.yaml

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: paimon-gateway-config
  namespace: paimon-gateway
data:
  DB_HOST: "postgresql.paimon-gateway.svc"
  DB_PORT: "5432"
  DB_NAME: "paimon_gateway"
  DB_USER: "paimon"
  DB_PASS: "paimon123"
  REDIS_HOST: "redis.paimon-gateway.svc"
  REDIS_PORT: "6379"
  GRAVITINO_URL: "http://gravitino-server.paimon-gateway.svc:8090"
  GRAVITINO_METALAKE: "prod_lake"
  MINIO_ENDPOINT: "http://minio.paimon-gateway.svc:9000"
  MINIO_ACCESS_KEY: "minioadmin"
  MINIO_SECRET_KEY: "minioadmin"
  MINIO_BUCKET: "paimon-query"
  FLINK_NAMESPACE: "paimon-gateway"
  FLINK_SESSION: "paimon-query-session"
  FLINK_IMAGE: "your-registry/flink-paimon-query:1.0.0"
  JWT_SECRET: "your-256-bit-secret-key-change-in-production"
```

#### 4.5 postgresql.yaml / redis.yaml / minio.yaml

分别部署 PostgreSQL、Redis、MinIO（含 PVC 持久化）。

### 5. 初始化数据库

```bash
# 执行 DDL
kubectl exec -it deploy/postgresql -n paimon-gateway -- \
  psql -U paimon -d paimon_gateway -f /sql/init-postgresql.sql

# 或通过 ConfigMap 挂载自动执行
```

### 6. 部署全流程

```bash
# 1. 创建 namespace
kubectl apply -f k8s/namespace.yaml

# 2. 部署基础设施（数据库、缓存、存储）
kubectl apply -f k8s/postgresql.yaml
kubectl apply -f k8s/redis.yaml
kubectl apply -f k8s/minio.yaml

# 3. 等待基础设施就绪
kubectl wait --for=condition=ready pod -l app=postgresql -n paimon-gateway --timeout=120s

# 4. 初始化数据库
kubectl apply -f k8s/configmap.yaml

# 5. 部署 Gateway API
kubectl apply -f k8s/gateway-api.yaml

# 6. 部署 Gateway Web
kubectl apply -f k8s/gateway-web.yaml

# 7. 部署 Ingress
kubectl apply -f k8s/ingress.yaml

# 8. 验证
kubectl get pods -n paimon-gateway
kubectl get svc -n paimon-gateway
kubectl get ingress -n paimon-gateway
```

### 7. 验证部署

```bash
# 检查所有 Pod
kubectl get pods -n paimon-gateway
# 期望：
# paimon-gateway-api-xxx    Running
# paimon-gateway-web-xxx    Running
# postgresql-xxx            Running
# redis-xxx                 Running
# minio-xxx                 Running
# gravitino-server-xxx      Running
# paimon-query-session-xxx  Running (JobManager + TaskManagers)
# flink-kubernetes-operator-xxx Running

# 测试 API
curl http://paimon-gateway-api:8080/actuator/health
# {"status":"UP"}

# 测试前端
curl -I http://paimon-gateway-web:80/
# HTTP/1.1 200 OK
```

## 验收标准

1. ✅ `paimon-gateway-api` 镜像构建成功，Pod 运行正常
2. ✅ `paimon-gateway-web` 镜像构建成功，Pod 运行正常
3. ✅ `flink-paimon-query` 镜像包含 QueryRunner jar
4. ✅ PostgreSQL Pod 运行正常，DDL 已执行
5. ✅ Redis Pod 运行正常
6. ✅ MinIO Pod 运行正常，bucket 已创建
7. ✅ Ingress 配置正确，浏览器可访问前端
8. ✅ 前端 Nginx 反向代理 /api/ 到后端
9. ✅ Actuator 健康检查通过
10. ✅ 所有组件在 `paimon-gateway` namespace 中

## 注意事项

- 生产环境务必修改 JWT_SECRET、DB_PASS、MINIO_SECRET_KEY
- PostgreSQL/Redis/MinIO 生产环境建议使用外部托管服务或 Operator
- 镜像仓库凭证需在 K8s 中配置 imagePullSecrets
- Flink ServiceAccount RBAC 必须在部署 Operator 后配置
- ConfigMap 中的密码建议改用 Secret 对象
