#!/usr/bin/env bash
set -Eeuo pipefail

readonly REPO_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
readonly PROJECT_NAME="hospitalflow-ci-${GITHUB_RUN_ID:-local-$$}-${GITHUB_RUN_ATTEMPT:-1}"
readonly APP_IMAGE="${HOSPITALFLOW_APP_IMAGE:-hospitalflow-app:phase1}"
readonly POSTGRES_PASSWORD="hospitalflow-ci-only-password"
readonly DASHBOARD_DB_USER="hospitalflow_dashboard_ci"
readonly DASHBOARD_DB_PASSWORD="hospitalflow-ci-dashboard-password"
readonly READY_TIMEOUT_SECONDS=360
readonly DATA_TIMEOUT_SECONDS=180
readonly FORECAST_TIMEOUT_SECONDS=30

export HOSPITALFLOW_APP_IMAGE="$APP_IMAGE"
export KAFKA_CLUSTER_ID=4L6g3nShT-eMCtK--X86sw
export KAFKA_TOPIC=hospital-patient-events
export POSTGRES_DB=hospitalflow
export POSTGRES_USER=hospitalflow
export POSTGRES_PASSWORD
export DASHBOARD_DB_USER DASHBOARD_DB_PASSWORD
export KAFKA_GROUP_ID=hospital-storage
export KAFKA_ANALYTICS_GROUP_ID=hospital-analytics
export HOSPITALFLOW_SCENARIO=normal
export HOSPITALFLOW_SIMULATION_SPEED=30
export DASHBOARD_BIND_ADDRESS=127.0.0.1
export DASHBOARD_PORT=18501

compose=(
    docker compose
    --project-name "$PROJECT_NAME"
    --project-directory "$REPO_ROOT"
    --file "$REPO_ROOT/docker-compose.yml"
    --profile simulator
    --profile storage
    --profile analytics
    --profile dashboard
    --profile ops
)

cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
        echo "CI smoke test failed; collecting service logs" >&2
        "${compose[@]}" logs --no-color --tail=100 >&2 || true
    fi
    if ! "${compose[@]}" down --volumes --remove-orphans; then
        echo "Failed to clean up isolated CI smoke-test resources" >&2
        (( status != 0 )) || status=1
    fi
    exit "$status"
}
trap cleanup EXIT

docker run --rm --entrypoint python "$APP_IMAGE" -c '
from hospitalflow.migrations import MIGRATIONS_DIR

expected = {"002_analytics_forecasting", "003_bounded_retention"}
found = {path.stem for path in MIGRATIONS_DIR.glob("*.sql")}
missing = expected - found
if missing:
    raise SystemExit(
        f"Expected migration files were not discoverable in the image at "
        f"{MIGRATIONS_DIR}: {sorted(missing)}"
    )
print(f"Discovered database migrations in the image: {sorted(found)}")
'

echo "Starting isolated HospitalFlow smoke-test stack: $PROJECT_NAME"
"${compose[@]}" up --detach --no-build --wait \
    --wait-timeout "$READY_TIMEOUT_SECONDS"

topic_description="$(
    "${compose[@]}" exec --no-TTY kafka \
        /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka:9092 \
        --describe --topic "$KAFKA_TOPIC"
)"
if [[ ! "$topic_description" =~ PartitionCount:[[:space:]]1([[:space:]]|$) ]]; then
    echo "Expected the initialized Kafka topic to have one partition" >&2
    exit 1
fi

migration_count="$(
    "${compose[@]}" exec --no-TTY postgres \
        psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At \
        -c "SELECT count(*) FROM schema_migrations WHERE version IN ('002_analytics_forecasting', '003_bounded_retention');"
)"
if [[ "$migration_count" != "2" ]]; then
    echo "Expected both database migrations to be recorded; found: $migration_count" >&2
    exit 1
fi
migration_index_count="$(
    "${compose[@]}" exec --no-TTY postgres \
        psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At \
        -c "SELECT count(*) FROM pg_indexes WHERE schemaname = 'public' AND indexname IN ('processed_events_retention_idx', 'analytics_state_retention_idx', 'forecast_observations_retention_idx', 'wait_forecasts_retention_idx');"
)"
if [[ "$migration_index_count" != "4" ]]; then
    echo "Expected all four retention indexes from the migrations; found: $migration_index_count" >&2
    exit 1
fi

"${compose[@]}" exec --no-TTY dashboard \
    python -m pytest -q tests/integration/test_migrations.py

"${compose[@]}" exec --no-TTY \
    --env "DASHBOARD_DB_USER=${DASHBOARD_DB_USER}" \
    --env "DASHBOARD_DB_PASSWORD=${DASHBOARD_DB_PASSWORD}" \
    dashboard python -m hospitalflow.dashboard_role
"${compose[@]}" exec --no-TTY \
    --env "DASHBOARD_DB_USER=${DASHBOARD_DB_USER}" \
    --env "DASHBOARD_DB_PASSWORD=${DASHBOARD_DB_PASSWORD}" \
    dashboard python -m pytest -q tests/integration/test_dashboard_role.py

deadline=$((SECONDS + DATA_TIMEOUT_SECONDS))
matching_events=0
while (( SECONDS < deadline )); do
    matching_events="$(
        "${compose[@]}" exec --no-TTY postgres \
            psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At \
            -c "SELECT count(*) FROM raw_events AS r JOIN metrics_snapshots AS m ON m.source_event_id = r.event_id;" \
            2>/dev/null | tr -d '[:space:]' || true
    )"
    if [[ "$matching_events" =~ ^[0-9]+$ ]] && (( matching_events > 0 )); then
        break
    fi
    sleep 2
done
if [[ ! "$matching_events" =~ ^[0-9]+$ ]] || (( matching_events == 0 )); then
    echo "No generated event was found in both raw storage and derived metrics within ${DATA_TIMEOUT_SECONDS}s" >&2
    exit 1
fi

deadline=$((SECONDS + FORECAST_TIMEOUT_SECONDS))
forecasted_snapshots=0
while (( SECONDS < deadline )); do
    forecasted_snapshots="$(
        "${compose[@]}" exec --no-TTY postgres \
            psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At \
            -c "SELECT count(*) FROM metrics_snapshots WHERE forecast_processed_at_utc IS NOT NULL;" \
            2>/dev/null | tr -d '[:space:]' || true
    )"
    if [[ "$forecasted_snapshots" =~ ^[0-9]+$ ]] && (( forecasted_snapshots > 0 )); then
        break
    fi
    sleep 2
done
if [[ ! "$forecasted_snapshots" =~ ^[0-9]+$ ]] || (( forecasted_snapshots == 0 )); then
    echo "Forecast worker did not process any snapshots within ${FORECAST_TIMEOUT_SECONDS}s" >&2
    exit 1
fi

for group in "$KAFKA_GROUP_ID" "$KAFKA_ANALYTICS_GROUP_ID"; do
    group_state="$(
        "${compose[@]}" exec --no-TTY kafka \
            /opt/kafka/bin/kafka-consumer-groups.sh \
            --bootstrap-server kafka:9092 --describe --group "$group" --state
    )"
    if ! grep -Eq "^${group}[[:space:]].*Stable[[:space:]]+[1-9][0-9]*([[:space:]]|$)" \
        <<<"$group_state"; then
        echo "Expected Kafka consumer group $group to have active members in Stable state" >&2
        printf '%s\n' "$group_state" >&2
        exit 1
    fi
done

for service in simulator storage analytics dashboard; do
    if [[ -z "$("${compose[@]}" ps --status running --quiet "$service")" ]]; then
        echo "Expected service $service to remain running" >&2
        exit 1
    fi
done

"${compose[@]}" exec --no-TTY dashboard python -c \
    'import confluent_kafka, numpy, pandas, plotly, psycopg, streamlit; import hospitalflow.analytics_consumer, hospitalflow.consumer, hospitalflow.migrations, hospitalflow.producer'
"${compose[@]}" exec --no-TTY dashboard python -c \
    'import urllib.request; response = urllib.request.urlopen("http://127.0.0.1:8501/_stcore/health", timeout=5); assert response.status == 200'
"${compose[@]}" exec --no-TTY dashboard python - <<'PY'
from streamlit.testing.v1 import AppTest

app = AppTest.from_file("app/dashboard.py").run(timeout=60)
if len(app.exception):
    details = "\n".join(str(item.value) for item in app.exception)
    raise AssertionError(f"Dashboard raised Streamlit errors:\n{details}")

markdown = "\n".join(str(item.value) for item in app.markdown)
if "HospitalFlow" not in markdown:
    raise AssertionError("Dashboard brand did not render")
if "Recent synthetic patient events" not in markdown:
    raise AssertionError("Patient event section did not render")
if not any(item.value == "Key metrics" for item in app.subheader):
    raise AssertionError("Dashboard KPI section did not render")
if len(app.dataframe) == 0:
    raise AssertionError("Dashboard did not render persisted data tables")
if len(app.error):
    details = "\n".join(str(item.value) for item in app.error)
    raise AssertionError(f"Dashboard displayed application errors:\n{details}")
print("Streamlit dashboard rendered successfully with persisted data")
PY

echo "CI smoke test passed: topic, migrations, independent consumers, stored events, metrics, and dashboard."
