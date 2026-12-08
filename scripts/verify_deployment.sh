#!/usr/bin/env bash
set -euo pipefail

readonly APP_ROOT=/opt/hospitalflow
readonly ENV_FILE=.env
release_dir="${HOSPITALFLOW_RELEASE_DIR:-}"
if [[ ! "$release_dir" =~ ^/opt/hospitalflow/releases/(legacy-[0-9a-f]{40}|[0-9a-f]{40}-[0-9]+-[0-9]+)$ ]]; then
    echo "HOSPITALFLOW_RELEASE_DIR must identify an installed release" >&2
    exit 1
fi

cd "$APP_ROOT"
domain="$(sed -n 's/^CADDY_DOMAIN=//p' "$ENV_FILE" | head -n 1)"
if [[ -z "$domain" ]]; then
    echo "CADDY_DOMAIN is missing from /opt/hospitalflow/.env" >&2
    exit 1
fi

compose=(
    docker compose
    --env-file "$ENV_FILE"
    --profile ops
    -f "${release_dir}/compose.production.yml"
)

curl --fail --silent --show-error --retry 30 --retry-delay 3 \
    --retry-connrefused --max-time 10 "https://${domain}/_stcore/health" >/dev/null
curl --fail --silent --show-error --max-time 10 "https://${domain}/" >/dev/null

for service in simulator storage analytics dashboard; do
    if [[ -z "$("${compose[@]}" ps --status running --quiet "$service")" ]]; then
        echo "Deployment worker or dashboard is not running: $service" >&2
        exit 1
    fi
done

freshness_sql="
SELECT (
    EXISTS (
        SELECT 1 FROM raw_events
        WHERE emitted_at_utc >= now() - interval '90 seconds'
    )
    AND EXISTS (
        SELECT 1 FROM metrics_snapshots
        WHERE calculated_at_utc >= now() - interval '90 seconds'
    )
    AND EXISTS (
        SELECT 1
        FROM raw_events AS r
        JOIN metrics_snapshots AS m ON m.source_event_id = r.event_id
        WHERE r.emitted_at_utc >= now() - interval '90 seconds'
          AND m.calculated_at_utc >= now() - interval '90 seconds'
    )
);"
deadline=$((SECONDS + 180))
freshness="f"
while (( SECONDS < deadline )); do
    freshness="$(
        "${compose[@]}" exec --no-TTY postgres \
            sh -ec 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "$1"' \
            sh "$freshness_sql" 2>/dev/null || true
    )"
    freshness="${freshness//[[:space:]]/}"
    if [[ "$freshness" == "t" ]]; then
        break
    fi
    sleep 3
done
if [[ "$freshness" != "t" ]]; then
    echo "Recent raw events and matching derived metrics were not observed within 180 seconds" >&2
    exit 1
fi

"${compose[@]}" ps
echo "Deployment verification passed: HTTPS dashboard, running workers, and recent persisted pipeline data."
