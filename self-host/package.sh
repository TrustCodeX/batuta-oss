#!/usr/bin/env bash
set -euo pipefail

version=${1:?informe a versão}
engine_digest=${2:?informe o digest do motor}
console_digest=${3:?informe o digest do console}
destination=${4:?informe o diretório de destino}

[[ $version =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]
[[ $engine_digest =~ ^sha256:[0-9a-f]{64}$ ]]
[[ $console_digest =~ ^sha256:[0-9a-f]{64}$ ]]

root=$(cd "$(dirname "$0")/.." && pwd)
package=$(mktemp -d)
trap 'rm -rf "$package"' EXIT

bundle="batuta-self-host-$version"
mkdir -p "$destination" "$package/$bundle"
install -m 755 "$root/self-host/init.sh" "$package/$bundle/init.sh"
install -m 644 "$root/self-host/README.md" "$root/docs/workflow-environments.md" "$root/examples/worker.py" "$package/$bundle/"
for notice in LICENSE NOTICE; do
  if [[ -f $root/$notice ]]; then
    install -m 644 "$root/$notice" "$package/$bundle/"
  fi
done
sed \
  -e "s|__BATUTA_ENGINE_IMAGE__|docker.io/trustcodex/batuta-engine:$version@$engine_digest|" \
  -e "s|__BATUTA_CONSOLE_IMAGE__|docker.io/trustcodex/batuta-console:$version@$console_digest|" \
  "$root/self-host/compose.yml.in" > "$package/$bundle/docker-compose.yml"

printf 'docker.io/trustcodex/batuta-engine:%s@%s\ndocker.io/trustcodex/batuta-console:%s@%s\n' \
  "$version" "$engine_digest" "$version" "$console_digest" > "$destination/images.txt"
if [[ -n "${BATUTA_SLACK_DIGEST:-}" ]]; then
  [[ $BATUTA_SLACK_DIGEST =~ ^sha256:[0-9a-f]{64}$ ]]
  printf 'docker.io/trustcodex/batuta-engine:slack-%s@%s\n' "$version" "$BATUTA_SLACK_DIGEST" >> "$destination/images.txt"
fi
if [[ -n "${BATUTA_TELEGRAM_DIGEST:-}" ]]; then
  [[ $BATUTA_TELEGRAM_DIGEST =~ ^sha256:[0-9a-f]{64}$ ]]
  printf 'docker.io/trustcodex/batuta-engine:telegram-%s@%s\n' "$version" "$BATUTA_TELEGRAM_DIGEST" >> "$destination/images.txt"
fi
if [[ -n "${BATUTA_EWORK_DIGEST:-}" ]]; then
  [[ $BATUTA_EWORK_DIGEST =~ ^sha256:[0-9a-f]{64}$ ]]
  printf 'docker.io/trustcodex/batuta-engine:ework-%s@%s\n' "$version" "$BATUTA_EWORK_DIGEST" >> "$destination/images.txt"
fi
tar -czf "$destination/$bundle.tar.gz" -C "$package" "$bundle"
(cd "$destination" && sha256sum "$bundle.tar.gz" images.txt > SHA256SUMS)
