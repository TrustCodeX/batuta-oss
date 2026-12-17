#!/bin/bash
# Run against a fresh internal network only. No host ports or Docker socket in the runner.
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
out=${1:?absolute directory containing the ARM64 candidate}
test -x "$out/candidate"
work=$(mktemp -d "$out/p8.XXXXXXXX")
echo "Measurements: $work"
cd "$work"
net="batuta-p8-$$"
export DOCKER_DEFAULT_PLATFORM=linux/arm64
docker network create --internal "$net" >/dev/null
owned=()
cleanup() {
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
VARS
start pg pg -m 4g --env-file pg.env postgres:17-alpine
start js broker -m 512m nats:2.11-alpine -js -sd /data
for _ in {1..40}; do
  if docker exec "$net-pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
  sleep 1
done
for i in a b; do
  start "engine-$i" "$i" --env-file engine.env --cpus 1 -m 768m --memory-swap 768m \
    -e BATUTA_WORKER_NATS_QUEUES=bench -e BATUTA_WORKER_NATS_STREAM=WORK \
    -e BATUTA_WORKER_NATS_URL=nats://broker:4222 -v "$out/candidate:/engine:ro" \
    --entrypoint /engine batuta-17-runner
  for _ in {1..40}; do
    if docker exec "$net-engine-$i" python -c 'import urllib.request; urllib.request.urlopen("http://localhost:8080/readyz",timeout=2)' 2>/dev/null; then break; fi
    sleep 1
  done
done
docker exec -i "$net-pg" psql -U postgres -v ON_ERROR_STOP=1 <"$here/p8.sql"
for slots in 500 1000; do
  python3 "$here/p8_control.py" "$slots" "$net" | tee "$slots.log"
  sleep 6
done
