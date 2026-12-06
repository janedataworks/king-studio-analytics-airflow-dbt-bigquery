#!/usr/bin/env bash
# Deploy the checked-out code on the VM: build the image, migrate + dbt deps (airflow-init), restart Airflow,
# then fail if a DAG does not import. Run as the deploy user in /opt/king-studio.
# Called by .github/workflows/deploy.yml after CI passes on main; can also be run by hand.
set -euo pipefail
cd "$(dirname "$0")/.."

for f in .env secrets/gcp-sa.json; do
  [ -f "$f" ] || { echo "Missing $f (copy it from the laptop with scp, see the VM runbook)" >&2; exit 1; }
done
grep -q '^DBT_TARGET=prod$' .env || { echo ".env must set DBT_TARGET=prod on the VM" >&2; exit 1; }

echo "== Deploying $(git log -1 --format='%h %s')"
docker compose build
docker compose run --rm airflow-init        # DB migrations, admin user, dbt deps
docker compose up -d --remove-orphans

echo "== Waiting for the scheduler to be healthy"
for _ in $(seq 1 30); do
  state=$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q airflow-scheduler)" 2>/dev/null || true)
  [ "$state" = "healthy" ] && break
  sleep 10
done
[ "$state" = "healthy" ] || { echo "Scheduler not healthy: $state" >&2; docker compose ps; exit 1; }

echo "== DAG import errors"
errors=$(docker compose exec -T airflow-scheduler airflow dags list-import-errors -o plain 2>/dev/null | grep -v '^No data found' || true)
if [ -n "$errors" ]; then echo "$errors" >&2; exit 1; fi
docker compose exec -T airflow-scheduler airflow dags list -o plain 2>/dev/null | grep -E 'marketing_daily|product_daily|dbt_manual_shared'

docker image prune -f >/dev/null
echo "== Deploy OK"
