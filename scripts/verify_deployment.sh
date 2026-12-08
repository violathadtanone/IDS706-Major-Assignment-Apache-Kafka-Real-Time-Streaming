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
compose=(
    docker compose
    --env-file "$ENV_FILE"
    --profile ops
    -f "${release_dir}/compose.production.yml"
)

for service in postgres kafka; do
    container_id="$("${compose[@]}" ps --quiet "$service")"
    if [[ -z "$container_id" ]] \
        || [[ "$(docker inspect --format '{{.State.Health.Status}}' "$container_id")" != "healthy" ]]; then
        echo "Deployment infrastructure service is not healthy: $service" >&2
        exit 1
    fi
done

for service in simulator storage analytics; do
    if [[ -z "$("${compose[@]}" ps --status running --quiet "$service")" ]]; then
        echo "Deployment worker is not running: $service" >&2
        exit 1
    fi
done

for group in \
    "$(sed -n 's/^KAFKA_GROUP_ID=//p' "$ENV_FILE" | head -n 1)" \
    "$(sed -n 's/^KAFKA_ANALYTICS_GROUP_ID=//p' "$ENV_FILE" | head -n 1)"; do
    group_state="$(
        "${compose[@]}" exec --no-TTY kafka \
            /opt/kafka/bin/kafka-consumer-groups.sh \
            --bootstrap-server kafka:9092 --describe --group "$group" --state
    )"
    if ! grep -Eq "^${group}[[:space:]].*Stable[[:space:]]+[1-9][0-9]*([[:space:]]|$)" \
        <<<"$group_state"; then
        echo "Kafka consumer group is not stable with an active member: $group" >&2
        printf '%s\n' "$group_state" >&2
        exit 1
    fi
done

ssl_enabled="$(
    "${compose[@]}" exec --no-TTY postgres \
        sh -ec 'PGPASSWORD="$POSTGRES_PASSWORD" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "SHOW ssl"'
)"
if [[ "$ssl_enabled" != "on" ]]; then
    echo "PostgreSQL TLS is not enabled" >&2
    exit 1
fi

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
            sh -ec 'PGPASSWORD="$POSTGRES_PASSWORD" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "$1"' \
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
echo "Deployment verification passed: healthy Kafka/PostgreSQL, active workers and consumer groups, PostgreSQL TLS, and fresh persisted pipeline data."
