#!/usr/bin/env bash
set -euo pipefail
umask 077

if (( $# != 1 )); then
  printf 'Uso: %s DIRETÓRIO_DA_STACK < URL_POSTGRES\n' "$0" >&2
  exit 2
fi
IFS= read -r database_url
if [[ ! "$database_url" =~ ^postgres(ql)?://[^[:space:]#\$\'\"\\]+$ ]]; then
  printf 'A entrada deve conter uma URL PostgreSQL com credenciais codificadas.\n' >&2
  exit 2
fi
cd "$1"
test -O .env
test "$(stat -c '%a' .env)" = 600
test -d releases || mkdir -m 700 releases
lock=.batuta-promotion
if ! mkdir "$lock"; then
  printf 'Outra operação de produção está em andamento.\n' >&2
  exit 1
fi

old_engine_stopped=false
postgres_is_authoritative=false
backup=
cleanup() {
  local status=$?
  trap - EXIT
  if (( status != 0 )) && "$old_engine_stopped"; then
    if "$postgres_is_authoritative"; then
      printf 'Mantenha PostgreSQL como origem após liberar tráfego. Backup anterior em %s.\n' "$backup" >&2
    elif docker compose start engine; then
      printf 'Motor anterior reiniciado. O snapshot original foi preservado em %s.\n' "$backup" >&2
    else
      printf 'Falha ao reiniciar o motor anterior. Backup em %s.\n' "$backup" >&2
    fi
  fi
  rm -f -- "$lock/postgres.env"
  rmdir -- "$lock"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

engine="$(docker compose ps -q engine)"
test -n "$engine"
origin="$(docker compose port console 8080)"
curl -fsS --max-time 10 "http://$origin/readyz" |
  jq -e '.storage == "up" and .backend == "file"' >/dev/null
docker compose exec -T engine /batuta backup-state >/dev/null

backup="$(mktemp -d 'releases/before-postgres.XXXXXX')"
cp -p -- .env "$backup/.env"
cp -p -- compose.yml "$backup/compose.yml"
awk '!/^BATUTA_(DATABASE_URL|REQUIRE_POSTGRES|IMPORT_SNAPSHOT|PAYLOAD_DIR)=/' .env > "$lock/postgres.env"
printf '\nBATUTA_REQUIRE_POSTGRES=true\nBATUTA_DATABASE_URL=%s\n' "$database_url" >> "$lock/postgres.env"
unset database_url
docker compose --env-file "$lock/postgres.env" config --quiet

old_engine_stopped=true
docker compose stop engine
docker cp "$engine:/data/state.json" "$backup/state.json"
chmod 600 "$backup/state.json"

docker compose --env-file "$lock/postgres.env" run --rm --no-deps -T \
  -e BATUTA_IMPORT_SNAPSHOT=/data/state.json engine import-postgres

# The old volume still contains the immutable pre-cutover snapshot and payloads.
# Once public traffic can reach PostgreSQL, automatic rollback to that file is unsafe.
mv -- "$lock/postgres.env" .env
postgres_is_authoritative=true
docker compose up -d --no-deps --no-build engine
for ((i=0; i<30; i++)); do
  if curl -fsS --max-time 4 "http://$origin/readyz" 2>/dev/null |
    jq -e '.storage == "up" and .backend == "postgresql"' >/dev/null; then
    printf 'Batuta utiliza PostgreSQL. Snapshot anterior protegido em %s.\n' "$backup"
    exit 0
  fi
  sleep 2
done
printf 'A API não confirmou a prontidão do PostgreSQL na janela esperada.\n' >&2
exit 1
