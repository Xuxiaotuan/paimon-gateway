#!/usr/bin/env bash
set -euo pipefail

# Safe upgrade helper for bigdata-lab Flink (1.20.1) + Paimon maintenance PVC `lakehouse-artifacts`
# Upgrades paimon-flink-1.20 & paimon-s3 from 1.0.0 -> 1.2.0 while preserving backups and Flink savepoints.

NAMESPACE="${NAMESPACE:-bigdata-lab}"
PAIMON_VERSION="1.2.0"
FLINK_MINOR="1.20"
MAVEN_BASE="https://maven.aliyun.com/repository/public/org/apache/paimon"

echo "[1/4] Checking active Flink jobs on flink-paimon-120-jobmanager..."
kubectl -n "$NAMESPACE" exec deploy/flink-paimon-120-jobmanager -- curl -sf http://localhost:8081/jobs/overview
echo ""
echo "IMPORTANT: Stop running streaming jobs with Savepoints before swapping JARs:"
echo "  kubectl -n $NAMESPACE exec deploy/flink-paimon-120-jobmanager -- /opt/flink/bin/flink stop --savepointPath s3://warehouse/flink-savepoints/upgrade-1.2.0 <JOB_ID>"
echo ""
read -r -p "Confirm all running streaming jobs have been stopped with savepoints? [y/N] " confirm
if [[ "$confirm" != "y" && "$confirm" != "Y" ]]; then
  echo "Aborted safely before modifying lakehouse-artifacts."
  exit 0
fi

echo "[2/4] Downloading Paimon ${PAIMON_VERSION} JARs into a temporary pod mounted on lakehouse-artifacts..."
kubectl -n "$NAMESPACE" run paimon-artifact-upgrader --rm -i --restart=Never \
  --image=curlimages/curl:8.10.1 \
  --overrides='{
    "spec": {
      "containers": [{
        "name": "paimon-artifact-upgrader",
        "image": "curlimages/curl:8.10.1",
        "command": ["sh", "-euo", "pipefail", "-c",
          "mkdir -p /artifacts/flink/backup-1.0.0 && \
           mv -f /artifacts/flink/paimon-flink-1.20-1.0.0.jar /artifacts/flink/backup-1.0.0/ || true && \
           mv -f /artifacts/flink/paimon-s3-1.0.0.jar /artifacts/flink/backup-1.0.0/ || true && \
           curl -fsSL '"$MAVEN_BASE"'/paimon-flink-'"$FLINK_MINOR"'/'"$PAIMON_VERSION"'/paimon-flink-'"$FLINK_MINOR"'-'"$PAIMON_VERSION"'.jar -o /artifacts/flink/paimon-flink-'"$FLINK_MINOR"'-'"$PAIMON_VERSION"'.jar && \
           curl -fsSL '"$MAVEN_BASE"'/paimon-s3/'"$PAIMON_VERSION"'/paimon-s3-'"$PAIMON_VERSION"'.jar -o /artifacts/flink/paimon-s3-'"$PAIMON_VERSION"'.jar && \
           ls -lh /artifacts/flink/paimon-*.jar"
        ],
        "volumeMounts": [{"name": "artifacts", "mountPath": "/artifacts"}]
      }],
      "volumes": [{"name": "artifacts", "persistentVolumeClaim": {"claimName": "lakehouse-artifacts"}}]
    }
  }'

echo "[3/4] Rolling flink-paimon-120 JobManager & TaskManagers to load Paimon ${PAIMON_VERSION}..."
kubectl -n "$NAMESPACE" rollout restart deploy/flink-paimon-120-jobmanager deploy/flink-paimon-120-taskmanager
kubectl -n "$NAMESPACE" rollout status deploy/flink-paimon-120-jobmanager --timeout=180s
kubectl -n "$NAMESPACE" rollout status deploy/flink-paimon-120-taskmanager --timeout=180s

echo "[4/4] Verifying loaded Paimon JARs inside JobManager:"
kubectl -n "$NAMESPACE" exec deploy/flink-paimon-120-jobmanager -- ls -lh /opt/flink/lib | grep paimon
echo "Upgrade complete. Restore your streaming jobs from s3://warehouse/flink-savepoints/upgrade-1.2.0."
