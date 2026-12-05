# `bigdata-lab` Kubernetes Overlay

本 Overlay 将 `paimon-gateway` 直接接入 `bigdata-lab` 现网集群的 `MySQL 8.4 JdbcCatalog`、`RustFS 1.0.0 (S3)` 与 `Gravitino` 元数据服务，并使用 `Longhorn` 存储类。

## 部署前准备

在 `paimon-gateway` 命名空间创建两个 Secret（禁止将凭据提交进 Git）：

```bash
kubectl -n paimon-gateway create secret generic bigdata-lab-paimon-credentials \
  --from-literal=jdbc-user='<PAIMON_JDBC_USER>' \
  --from-literal=jdbc-password='<PAIMON_JDBC_PASSWORD>' \
  --from-literal=rustfs-access-key='<RUSTFS_ACCESS_KEY>' \
  --from-literal=rustfs-secret-key='<RUSTFS_SECRET_KEY>'
```

## 校验渲染与部署

```bash
kubectl kustomize infra/k8s-overlays/bigdata-lab
kubectl apply -k infra/k8s-overlays/bigdata-lab
```
