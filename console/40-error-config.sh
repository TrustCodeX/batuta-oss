#!/bin/sh
# Only the public ingest key goes to the browser. Invalid settings fail closed
# for reporting without taking down the console.
set -eu
dsn=${SENTRY_DSN:-}
env=${SENTRY_ENVIRONMENT:-}
printf '%s\n' "set \$ingest '';" >/tmp/ingest.conf
printf '%s\n' 'window.batutaErrorConfig={};' >/tmp/error-config.js
[ -n "$dsn" ] || exit 0
case "$dsn$env" in *[!A-Za-z0-9_./:@-]*) echo 'Invalid error reporting config' >&2; exit 0;; esac
if printf '%s\n' "$dsn" | grep -Eq '^https://[A-Za-z0-9]+@o[0-9]+\.ingest(\.[a-z]+)?\.sentry\.io/[0-9]+$' &&
   printf '%s\n' "$env" | grep -Eq '^[A-Za-z0-9_-]+$'; then
  target=${dsn#*@}
  printf 'set $ingest https://%s;\n' "${target%%/*}" >/tmp/ingest.conf
  printf 'window.batutaErrorConfig={"dsn":"%s","environment":"%s"};\n' "$dsn" "$env" >/tmp/error-config.js
else
  echo 'Invalid error reporting config' >&2
fi
