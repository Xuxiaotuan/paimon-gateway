#!/usr/bin/env bash
set -euo pipefail

# One-click automated build, push, and Kubernetes deploy for paimon-gateway on bigdata-lab
# Two-service architecture:
#   1. gateway-api (Spring Boot control plane + embedded Vue 3 static UI, NodePort 30883)
#   2. pekko-query-server (stateless Paimon/RustFS query & inspection data plane)
# Usage: bash infra/k8s-overlays/bigdata-lab/deploy-bigdata-lab.sh [IMAGE_TAG]

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
REMOTE_HOST="${REMOTE_HOST:-xxt@xxt}"
REGISTRY="${REGISTRY:-100.97.53.78:5001/xxt}"
TAG="${1:-bigdata-lab-v2}"

echo "[1/4] Building pekko-query-server, gateway-api, and Vue 3 web locally..."
(cd "$REPO_ROOT/pekko-query-server" && sbt -batch verifyAssemblyContents)
(cd "$REPO_ROOT/gateway-api" && mvn -q -DskipTests package)
(cd "$REPO_ROOT/web" && npm run build)

echo "[2/4] Staging runtime Docker contexts (2 images) and syncing to $REMOTE_HOST..."
STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT
mkdir -p "$STAGE/pqs/health" "$STAGE/pqs/native" "$STAGE/gateway"

cp "$REPO_ROOT/pekko-query-server/target/scala-2.13/pekko-query-server-assembly-1.0.0.jar" "$STAGE/pqs/pekko-query-server.jar"
javac -d "$STAGE/pqs/health" "$REPO_ROOT/infra/pekko/PekkoHealthProbe.java"
(cd "$STAGE/pqs" && jar xf pekko-query-server.jar linux/amd64/libzstd-jni-1.5.5-11.so && mv linux/amd64/libzstd-jni-1.5.5-11.so native/ && rm -rf linux)
cat > "$STAGE/pqs/Dockerfile" <<'EOF'
FROM eclipse-temurin:17-jre-jammy
RUN mkdir -p /app/health /app/native /etc/paimon-query /tmp && chown -R 65534:65534 /app /etc/paimon-query /tmp
COPY --chown=65534:65534 pekko-query-server.jar /app/pekko-query-server.jar
COPY --chown=65534:65534 health/ /app/health/
COPY --chown=65534:65534 native/libzstd-jni-1.5.5-11.so /app/native/libzstd-jni-1.5.5-11.so
USER 65534:65534
EXPOSE 8091
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-Djava.io.tmpdir=/tmp", "-DZstdNativePath=/app/native/libzstd-jni-1.5.5-11.so", "-Dconfig.file=/etc/paimon-query/application-prod.conf", "-jar", "/app/pekko-query-server.jar"]
EOF

cp "$REPO_ROOT/gateway-api/target/gateway-api-1.0.0-SNAPSHOT.jar" "$STAGE/gateway/gateway-api.jar"
cp -r "$REPO_ROOT/web/dist" "$STAGE/gateway/static"
cat > "$STAGE/gateway/Dockerfile" <<'EOF'
FROM eclipse-temurin:17-jre-jammy
RUN groupadd --gid 10001 gateway && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin gateway \
    && mkdir -p /app/static /results /tmp && chown 10001:10001 /results /tmp
WORKDIR /app
COPY --chown=0:0 gateway-api.jar ./gateway-api.jar
COPY --chown=0:0 static/ ./static/
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-Djava.io.tmpdir=/tmp", "-jar", "/app/gateway-api.jar"]
EOF

rsync -az --delete "$STAGE/" "$REMOTE_HOST:/tmp/paimon-gateway-build/"

echo "[3/4] Building & pushing 2 linux/amd64 images to $REGISTRY (tag=$TAG)..."
ssh "$REMOTE_HOST" "set -euo pipefail
TMP_DOCKER_CFG=\$(mktemp -d)
trap 'rm -rf \$TMP_DOCKER_CFG /tmp/paimon-gateway-build' EXIT
kubectl -n bigdata-lab get secret xxt-harbor-pull -o jsonpath='{.data.\.dockerconfigjson}' | base64 -d > \"\$TMP_DOCKER_CFG/config.json\"
docker --config \"\$TMP_DOCKER_CFG\" build -t $REGISTRY/paimon-pekko-query-server:$TAG /tmp/paimon-gateway-build/pqs
docker --config \"\$TMP_DOCKER_CFG\" build -t $REGISTRY/paimon-gateway-api:$TAG /tmp/paimon-gateway-build/gateway
docker --config \"\$TMP_DOCKER_CFG\" push $REGISTRY/paimon-pekko-query-server:$TAG
docker --config \"\$TMP_DOCKER_CFG\" push $REGISTRY/paimon-gateway-api:$TAG"

echo "[4/4] Applying Kustomize overlay to Kubernetes..."
kubectl kustomize "$REPO_ROOT/infra/k8s-overlays/bigdata-lab" | ssh "$REMOTE_HOST" "kubectl apply -f -"
ssh "$REMOTE_HOST" "kubectl -n paimon-gateway rollout status statefulset/postgresql --timeout=180s && \
  kubectl -n paimon-gateway rollout status deploy/pekko-query-server --timeout=180s && \
  kubectl -n paimon-gateway rollout status deploy/gateway-api --timeout=180s"

echo "Deployed successfully (2 services)! Web UI + API: http://xxt:30883"
