#!/bin/bash
# Run against a fresh internal network only. No host ports or Docker socket in the runner.
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
out=${1:?absolute directory containing the ARM64 candidate}
test -x "$out/candidate"
mode=${2:-p8}
case "$mode" in
  p8) ;;
  p14|p15)
    export P12_AUDIT=true P13_BATCHES=true P14_STARTS=true
    if [[ "$mode" == p15 ]]; then
      P10_SECONDS=1800 P11_SCENARIO=250-1 bash "$here/p8.sh" "$out" p10
    else
      status=0
      for loss in 0 1; do
        P10_SECONDS=900 P11_SCENARIO="500-$loss" bash "$here/p8.sh" "$out" p10 || status=1
      done
      exit "$status"
    fi
    exit 0 ;;
  p11|p12|p13)
    status=0
    rates=(300 500 1000)
    if [[ "$mode" == p12 || "$mode" == p13 ]]; then
      export P12_AUDIT=true
      rates=(200 300 500 1000)
    fi
    if [[ "$mode" == p13 ]]; then
      export P13_BATCHES=true
      rates=(200 250 300 500 1000)
    fi
    for rate in "${rates[@]}"; do
      for loss in 0 1; do
        P11_SCENARIO="$rate-$loss" bash "$here/p8.sh" "$out" p10 || status=1
      done
    done
    exit "$status" ;;
  p10) export P10_SUSTAINED=1; mode=p9; test -x "$out/p9workers" ;;
  p9) test -x "$out/p9workers" ;;
  *) exit 2 ;;
esac
work=$(mktemp -d "$out/$mode.XXXXXXXX")
echo "Measurements: $work"
cd "$work"
net="batuta-$mode-$$"
export DOCKER_DEFAULT_PLATFORM=linux/arm64
docker network create --internal "$net" >/dev/null
owned=()
cleanup() {
  for i in a b; do
    if [[ "${P12_AUDIT:-}" == true ]]; then
      docker exec "$net-engine-$i" python -c '
import os,urllib.request
req=urllib.request.Request("http://127.0.0.1:8080/metrics?scope=transactions",headers={"Authorization":"Bearer "+os.environ["BATUTA_ADMIN_TOKEN"]})
for line in urllib.request.urlopen(req,timeout=12):
 if line.startswith(b"batuta_revision_phase_seconds") and b"phase=\"commit\"" in line: print(line.decode().strip())
' >"$i.commit" || true
    fi
    docker logs "$net-engine-$i" >"$i.log" 2>&1 || true
  done
  docker exec "$net-pg" psql -U postgres -Atc "select payload->>'status',count(*),count(distinct payload#>>'{input,id}') from batuta_record where bucket='runs' and run_created_at>now()-interval '1 day' group by 1" >final.txt || true
  for id in ${owned[@]+"${owned[@]}"}; do docker rm -fv "$id" >/dev/null; done
  docker network rm "$net" >/dev/null
  rm -f engine.env pg.env
}
trap cleanup EXIT
start() {
  local id
  id=$(docker run -d --name "$net-$1" --network "$net" --network-alias "$2" "${@:3}")
  owned+=("$id")
  echo "$id" >"$2.id"
}
pass=$(openssl rand -hex 24)
echo "POSTGRES_PASSWORD=$pass" >pg.env
cat >engine.env <<VARS
BATUTA_DATABASE_URL=postgres://postgres:$pass@pg:5432/postgres?sslmode=disable
BATUTA_ADMIN_TOKEN=$(openssl rand -hex 32)
BATUTA_WORKER_TOKEN=$(openssl rand -hex 32)
GOMEMLIMIT=340MiB
BATUTA_ADDR=:8080
BATUTA_WORKER_BATCHES=${P13_BATCHES:-false}
BATUTA_START_BATCHES=${P14_STARTS:-false}
BATUTA_BATCHED_AUDIT=${P12_AUDIT:-false}
BATUTA_GRANULAR_RUNS=${P10_SUSTAINED:+true}
VARS
pgargs=()
if [[ "${P12_AUDIT:-}" == true ]]; then
  pgargs=(-c track_wal_io_timing=on -c track_io_timing=on)
fi
start pg pg -m 4g --env-file pg.env postgres:17-alpine "${pgargs[@]+"${pgargs[@]}"}"
if [[ "$mode" == p9 ]]; then
  servers=nats://js1:4222,nats://js2:4222,nats://js3:4222
  for i in js1 js2 js3; do
    start "$i" "$i" -m 512m nats:2.11-alpine -js -sd /data -n "$i" \
      --cluster_name lab --cluster nats://0.0.0.0:6222 --cluster_advertise "$i:6222" \
      --client_advertise "$i:4222" --routes nats://js1:6222,nats://js2:6222,nats://js3:6222
  done
else
  servers=nats://broker:4222
  start js broker -m 512m nats:2.11-alpine -js -sd /data
fi
for _ in {1..40}; do
  if docker exec "$net-pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
  sleep 1
done
for i in a b; do
  start "engine-$i" "$i" --env-file engine.env --cpus 1 -m 768m --memory-swap 768m \
    -e BATUTA_WORKER_NATS_QUEUES=bench -e BATUTA_WORKER_NATS_STREAM=WORK \
    -e BATUTA_WORKER_NATS_URL="$servers" -v "$out/candidate:/engine:ro" \
    --entrypoint /engine batuta-17-runner
  for _ in {1..40}; do
    if docker exec "$net-engine-$i" python -c 'import urllib.request; urllib.request.urlopen("http://localhost:8080/readyz",timeout=2)' 2>/dev/null; then break; fi
    sleep 1
  done
done
docker exec -i "$net-pg" psql -U postgres -v ON_ERROR_STOP=1 <"$here/p8.sql"
if [[ "$mode" == p9 ]]; then
  if [[ "${P12_AUDIT:-}" == true ]]; then
    docker exec -i "$net-pg" psql -XAt -U postgres -v ON_ERROR_STOP=1 <"$here/p12.sql" >postgres.stats &
  fi
  python3 "$here/p8_control.py" 1000 "$net" "$out/p9workers" | tee p9.log
  exit 0
fi
if [[ "${P8_REPLAY:-}" == 1 ]]; then
  for round in 1 2 3; do
    python3 "$here/p8_control.py" 1000 "$net" | tee "replay-$round.log"
    sleep 6
  done
  exit 0
fi
for slots in 500 1000; do
  python3 "$here/p8_control.py" "$slots" "$net" | tee "$slots.log"
  sleep 6
done
