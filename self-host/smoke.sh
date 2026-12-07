#!/usr/bin/env bash
set -euo pipefail

version=${1:?informe a versão esperada}
revision=${2:?informe o commit esperado}
export COMPOSE_PROJECT_NAME=${COMPOSE_PROJECT_NAME:-batuta-self-host-smoke}

./init.sh
set -a
# shellcheck source=/dev/null
. ./.env
set +a

cleanup() {
  result=$?
  rm -f "$cookies"
  if (( result != 0 )); then
    docker compose logs --tail=60
  fi
  docker compose down --volumes
}

base="http://127.0.0.1:${BATUTA_PORT:-14914}"
cookies=$(mktemp)
trap cleanup EXIT
request() {
  curl --fail-with-body --silent --show-error --max-time 10 \
    --cookie "$cookies" --cookie-jar "$cookies" -H "Origin: $base" \
    -H 'Content-Type: application/json' "$@"
}

docker compose up -d --wait --wait-timeout 120
curl --fail --silent --show-error --max-time 10 "$base/" > /dev/null
curl --fail --silent --show-error --max-time 10 "$base/api/health" |
  jq -e --arg version "$version" --arg revision "$revision" \
    '.status == "ok" and .version == $version and .revision == $revision'

jq -nc '{username:"admin", password:env.BATUTA_LOCAL_ADMIN_PASSWORD}' |
  request --data-binary @- "$base/api/auth/local/login" |
  jq -e '.role == "admin" and .method == "local"'
request "$base/api/users" | jq -e 'length == 1 and .[0].username == "admin"'
ops_password=$(openssl rand -hex 24)
jq -nc --arg password "$ops_password" '{username:"operator",password:$password,role:"admin"}' |
  request --data-binary @- "$base/api/users" |
  jq -e '.username == "operator" and .role == "admin"'
jq -nc --arg password "$ops_password" '{username:"operator",password:$password}' |
  request --data-binary @- "$base/api/auth/local/login" |
  jq -e '.role == "admin" and .subject == "operator"'
request "$base/api/users" | jq -e '[.[] | select(.role == "admin")] | length == 2'

logic="$base/api/workflows/self-host-jsonlogic/1"
request -X PUT --data '{"steps":[{"id":"check","type":"JSON_LOGIC","input":{"rule":{">=":[{"var":"total"},100]},"data":"${workflow.input}"}}],"output":{"passed":"${check.output.result}"}}' "$logic" >/dev/null
request --data '{"input":{"total":120}}' "$logic/start" |
  jq -e '.status=="COMPLETED" and .output.passed==true'

workflow="$base/api/workflows/self-host-smoke/1"
request -X PUT --data '{"steps":[{"id":"aprovar","type":"HUMAN"}]}' "$workflow" > /dev/null
run=$(request --data '{}' "$workflow/start")
run_id=$(jq -er '.id' <<< "$run")
task_id=$(jq -er '.tasks.aprovar[0] | select(.status == "WAITING").id' <<< "$run")
request --data '{"output":{"approved":true}}' "$base/api/tasks/$task_id/resolve" |
  jq -e '.status == "COMPLETED"'
docker compose down
docker compose up -d --wait --wait-timeout 120
request "$base/api/runs/$run_id" | jq -e '.status == "COMPLETED"'
