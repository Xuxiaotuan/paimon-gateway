#!/usr/bin/env bash
set -euo pipefail

container_name="paimon-task8-postgresql-readonly-$$"

cleanup() {
  docker rm -f "$container_name" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker run --detach --name "$container_name" \
  --read-only \
  --user 70:70 \
  --tmpfs /tmp:uid=70,gid=70,mode=1777 \
  --tmpfs /var/lib/postgresql/data:uid=70,gid=70,mode=0700 \
  --tmpfs /var/run/postgresql:uid=70,gid=70,mode=0770 \
  --env POSTGRES_DB=paimon_gateway \
  --env POSTGRES_USER=paimon_gateway \
  --env POSTGRES_PASSWORD=task8-non-secret-test-password \
  postgres:16.10-alpine3.22 >/dev/null

for attempt in $(seq 1 30); do
  if docker exec "$container_name" pg_isready -U paimon_gateway -d paimon_gateway >/dev/null 2>&1; then
    docker exec "$container_name" sh -c \
      'test -S /var/run/postgresql/.s.PGSQL.5432 && test -w /var/run/postgresql'
    echo "postgresql read-only root startup verification passed"
    exit 0
  fi
  if test "$(docker inspect --format '{{.State.Status}}' "$container_name")" != running; then
    docker logs "$container_name" >&2
    exit 1
  fi
  sleep 1
done

docker logs "$container_name" >&2
echo "postgresql did not become ready within 30 seconds" >&2
exit 1
