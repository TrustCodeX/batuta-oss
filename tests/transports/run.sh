#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
out=${1:?absolute directory containing candidate and baseline-bin}
shift
export DOCKER_DEFAULT_PLATFORM=linux/arm64
net="transport-$$"
docker network create --internal "$net" >/dev/null
owned=()
cleanup(){
  for cid in ${owned[@]+"${owned[@]}"}; do docker rm -fv "$cid" >/dev/null; done
  owned=()
}
trap 'cleanup; docker network rm "$net" >/dev/null' EXIT
start() {
  local cid
  cid=$(docker run -d --network "$net" --network-alias "$1" --name "$net-$1" "${@:2}")
  owned+=("$cid")
}
for mode in "$@"; do
 echo "Starting $mode"
 start batuta-celery-pg --cpus 2 --memory 1536m -e POSTGRES_PASSWORD=benchmark-local-only postgres:17-alpine -c shared_preload_libraries=pg_stat_statements
 pg="$net-batuta-celery-pg"
 if [[ "$mode" == celery ]]; then
  start batuta-celery-rabbit --cpus 2 --memory 1536m -e RABBITMQ_DEFAULT_USER=bench -e RABBITMQ_DEFAULT_PASS=benchmark-local-only rabbitmq:4.2-alpine
 fi
 for i in {1..40};do if docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null;then break;fi;sleep 1;done
 docker exec -i "$pg" psql -v ON_ERROR_STOP=1 -U postgres <<'SQL'
CREATE EXTENSION pg_stat_statements;
CREATE ROLE batuta LOGIN PASSWORD 'benchmark-local-only';
CREATE ROLE celery LOGIN PASSWORD 'benchmark-local-only';
CREATE DATABASE batuta OWNER batuta;
CREATE DATABASE celery OWNER celery;
SQL
 system=batuta
 bin=candidate
 extra=()
 case "$mode" in
  jetstream|sustained)
   start broker --cpus 2 --memory 1536m nats:2.11-alpine -js
   extra=(-e BATUTA_WORKER_NATS_QUEUES=bench -e BATUTA_WORKER_NATS_STREAM=WORK -e BATUTA_WORKER_NATS_URL=nats://broker:4222)
   system=jetstream;;
  baseline) bin=baseline-bin;;
  http) ;;
  celery) system=celery; sleep 8;;
  *) exit 1;;
 esac
 if [[ "$mode" != celery ]]; then
  for pair in a b; do
   start "batuta-bench-$pair" --cpus 1 --memory 768m -v "$out/$bin:/engine:ro" -e BATUTA_ADDR=:8080 \
    -e BATUTA_ADMIN_TOKEN=benchmark-admin-token-32-characters -e BATUTA_WORKER_TOKEN=benchmark-worker-token-32-characters \
    -e 'BATUTA_DATABASE_URL=postgresql://batuta:benchmark-local-only@batuta-celery-pg/batuta?sslmode=disable' \
    ${extra[@]+"${extra[@]}"} batuta-17-runner /engine
  done
  sleep 2
 fi
 if [[ "$mode" == sustained ]]; then
  python3 -u inject.py "$net" "$out" | tee "$out/sustained.jsonl"
 else
  docker run --rm --network "$net" --cpus 4 --memory 2g -e TRIALS="${TRIALS:-3}" -v "$PWD:/bench:ro" batuta-17-runner python -u bench.py "$system" | tee "$out/$mode.jsonl" | cut -c1-360
 fi
 cleanup
done
