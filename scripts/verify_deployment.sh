#!/usr/bin/env bash
set -euo pipefail

cd /opt/hospitalflow
domain="$(sed -n 's/^CADDY_DOMAIN=//p' .env | head -n 1)"
if [[ -z "$domain" ]]; then
    echo "CADDY_DOMAIN is missing from /opt/hospitalflow/.env" >&2
    exit 1
fi

curl --fail --silent --show-error --retry 20 --retry-delay 3 \
    --retry-connrefused --max-time 10 "https://${domain}/_stcore/health" >/dev/null
curl --fail --silent --show-error --max-time 10 "https://${domain}/" >/dev/null
docker compose --env-file .env -f compose.production.yml ps
