#!/bin/sh
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo_root"

if [ ! -f .env ]; then
  cp .env.example .env
  printf '%s\n' "Created .env from .env.example; replace the local placeholder passwords before sharing this machine."
fi

docker compose config -q
docker compose up -d --build

wait_for_health() {
  service=$1
  timeout_seconds=$2
  elapsed=0
  while [ "$elapsed" -lt "$timeout_seconds" ]; do
    health=$(docker compose ps --format '{{.Health}}' "$service")
    state=$(docker compose ps --format '{{.State}}' "$service")
    if [ "$health" = "healthy" ]; then
      return 0
    fi
    if [ "$health" = "unhealthy" ] || [ "$state" = "exited" ]; then
      docker compose logs "$service"
      printf 'Service %s failed before becoming healthy.\n' "$service" >&2
      return 1
    fi
    sleep 5
    elapsed=$((elapsed + 5))
  done
  docker compose logs "$service"
  printf 'Timed out waiting for service %s to become healthy.\n' "$service" >&2
  return 1
}

for service in mqtt kafka mongodb mysql warehouse dashboard airflow; do
  wait_for_health "$service" 600
done

docker compose run --rm --no-deps master-init
docker compose run --rm --no-deps --entrypoint python simulator \
  -m src.simulator \
  --config /app/src/config/simulator.example.yaml \
  --backfill-days 7
docker compose run --rm --no-deps --entrypoint python raw-storage \
  -m src.demo \
  --wait-for-backfill-days 7 \
  --timeout-seconds 600

run_id="manual__demo_$(date -u +%Y%m%dT%H%M%S)"
docker compose exec -T airflow airflow dags unpause pid_telemetry_etl
docker compose exec -T airflow airflow dags trigger pid_telemetry_etl \
  --run-id "$run_id" \
  --conf '{"days": 7}'

elapsed=0
while [ "$elapsed" -lt 1200 ]; do
  state=$(
    docker compose exec -T airflow airflow dags list-runs \
      --dag-id pid_telemetry_etl \
      --output json |
      python3 -c '
import json
import sys

run_id = sys.argv[1]
runs = json.load(sys.stdin)
print(next((run.get("state", "") for run in runs if run.get("run_id") == run_id), ""))
' "$run_id"
  )
  if [ "$state" = "success" ]; then
    break
  fi
  if [ "$state" = "failed" ]; then
    docker compose logs airflow
    printf 'Airflow ETL run %s failed.\n' "$run_id" >&2
    exit 1
  fi
  sleep 5
  elapsed=$((elapsed + 5))
done

if [ "$state" != "success" ]; then
  docker compose logs airflow
  printf 'Timed out waiting for Airflow ETL run %s.\n' "$run_id" >&2
  exit 1
fi

printf '%s\n' \
  "Demo data is ready." \
  "Dashboard: http://localhost:${DASHBOARD_PORT:-8501}" \
  "Airflow:   http://localhost:${AIRFLOW_PORT:-8080}" \
  "ETL run:   $run_id" \
  "The Compose volumes were retained. Do not use 'docker compose down -v' if you want to keep data."
