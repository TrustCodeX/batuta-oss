#!/bin/sh
set -eu

cd "$(dirname "$0")"
if [ -e .env ] || [ -L .env ]; then
  printf '%s\n' '.env já existe. Os tokens atuais foram preservados.'
  exit 0
fi

admin_token=$(openssl rand -hex 32)
worker_token=$(openssl rand -hex 32)
admin_password=$(openssl rand -hex 24)

umask 077
tmp_env=$(mktemp .env.XXXXXX)
trap 'rm -f "$tmp_env"' EXIT
printf 'BATUTA_ADMIN_TOKEN=%s\nBATUTA_WORKER_TOKEN=%s\nBATUTA_LOCAL_ADMIN_PASSWORD=%s\n' \
  "$admin_token" "$worker_token" "$admin_password" > "$tmp_env"
printf 'BATUTA_SETTINGS_KEY=%s\n' "$(openssl rand -base64 32)" >> "$tmp_env"
if ! ln "$tmp_env" .env; then
  printf '%s\n' 'Falha ao criar .env. Confira o arquivo e as permissões.' >&2
  exit 1
fi
printf '%s\n' '.env criado. Entre com admin e a senha inicial BATUTA_LOCAL_ADMIN_PASSWORD.'
