#!/usr/bin/env bash
# Run the ignored benchmark against a disposable, loopback-only database.
set -euo pipefail
cd "$(dirname "$0")/.."
backend=${1:-}
password=$(openssl rand -hex 16)
case "$backend" in
  mysql) image=mysql:8.4; db_user=root; port=3306; ready=(mysqladmin -h127.0.0.1 -uroot -p"$password" ping)
    options=(-e MYSQL_ROOT_PASSWORD="$password"); args=()
    if [[ ${PLANS:-0} = 1 ]]; then
      args=(--slow-query-log=ON --long-query-time=0 --log-output=TABLE)
    fi ;;
  postgres) image=postgres:17; db_user=postgres; port=5432; ready=(pg_isready -U postgres -h 127.0.0.1)
    options=(-e POSTGRES_PASSWORD="$password"); args=()
    if [[ ${PLANS:-0} = 1 ]]; then
      args=(-c session_preload_libraries=auto_explain -c auto_explain.log_min_duration=0
        -c auto_explain.log_analyze=on -c auto_explain.log_timing=off)
    fi ;;
  *) echo "usage: $0 mysql|postgres [10000|100000|1000000|10000000]" >&2; exit 2 ;;
esac
export HISTORY_ROWS=${2:-10000}
case "$HISTORY_ROWS" in
  10000|100000|1000000|10000000) ;;
  *) echo "unsupported history size" >&2; exit 2 ;;
esac
if [[ ${PLANS:-0} = 1 ]]; then
  evidence=$(mktemp -d)
  echo "Saving database diagnostics in $evidence" >&2
fi
container=$(docker run -d --rm -p "127.0.0.1::$port" "${options[@]}" "$image" "${args[@]}")
trap 'docker rm -f "$container" >/dev/null' EXIT
for _ in {1..90}; do
  docker exec "$container" "${ready[@]}" >/dev/null 2>&1 && break
  sleep 1
done
docker exec "$container" "${ready[@]}" >/dev/null
address=$(docker port "$container" "$port/tcp")
export DURABLE_WORKFLOWS_TEST_DATABASE_URL="$backend://$db_user:$password@$address/$backend"
cargo test -p durable-workflows --no-default-features --features "$backend" \
  --test activity_execution runtime_cost::history_matrix -- --exact --ignored --nocapture
if [[ ${PLANS:-0} = 1 ]]; then
  case "$backend" in
    mysql) docker exec "$container" mysql -uroot -p"$password" -B -e \
      "SELECT rows_examined, query_time, sql_text FROM mysql.slow_log
       WHERE db LIKE 'dwt_%' ORDER BY start_time" >"$evidence/statements.tsv" ;;
    postgres) docker logs "$container" >"$evidence/plans.log" 2>&1 ;;
  esac
fi
