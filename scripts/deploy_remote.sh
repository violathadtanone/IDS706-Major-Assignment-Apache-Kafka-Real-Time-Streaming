#!/usr/bin/env bash
set -euo pipefail

readonly APP_ROOT=/opt/hospitalflow
readonly COMPOSE_FILE=compose.production.yml
readonly ENV_FILE=.env

if [[ ! "${HOSPITALFLOW_IMAGE:-}" =~ ^ghcr\.io/[a-z0-9._/-]+:[0-9a-f]{40}$ ]]; then
    echo "HOSPITALFLOW_IMAGE must be a GHCR image tagged with a commit SHA" >&2
    exit 1
fi

exec 9>"${APP_ROOT}/.deploy.lock"
if ! flock -n 9; then
    echo "Another HospitalFlow deployment is already running" >&2
    exit 1
fi

cd "$APP_ROOT"
if [[ ! -f "$ENV_FILE" ]]; then
    echo "Create /opt/hospitalflow/.env from deploy/.env.production.example first" >&2
    exit 1
fi
if ! grep -q '^APP_IMAGE=' "$ENV_FILE"; then
    echo "APP_IMAGE is missing from /opt/hospitalflow/.env" >&2
    exit 1
fi

previous_image="$(sed -n 's/^APP_IMAGE=//p' "$ENV_FILE" | head -n 1)"
next_env="${ENV_FILE}.next"
if ! awk -v image="$HOSPITALFLOW_IMAGE" '
    /^APP_IMAGE=/ { print "APP_IMAGE=" image; found = 1; next }
    { print }
    END { if (!found) exit 2 }
' "$ENV_FILE" > "$next_env"; then
    rm -f "$next_env"
    echo "Could not update APP_IMAGE in /opt/hospitalflow/.env" >&2
    exit 1
fi
chmod 600 "$next_env"
mv "$next_env" "$ENV_FILE"

compose=(docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE")
rollback() {
    status=$?
    trap - ERR
    if (( status != 0 )) && [[ -n "$previous_image" ]]; then
        echo "Deployment failed; restoring previous image ${previous_image}" >&2
        awk -v image="$previous_image" '
            /^APP_IMAGE=/ { print "APP_IMAGE=" image; next }
            { print }
        ' "$ENV_FILE" > "${ENV_FILE}.rollback"
        chmod 600 "${ENV_FILE}.rollback"
        mv "${ENV_FILE}.rollback" "$ENV_FILE"
        "${compose[@]}" pull
        "${compose[@]}" up -d --remove-orphans
        bash ./scripts/verify_deployment.sh
    fi
    exit "$status"
}
trap rollback ERR

"${compose[@]}" pull
"${compose[@]}" --profile ops run --rm migrate
"${compose[@]}" up -d --remove-orphans
"${compose[@]}" up -d --force-recreate caddy
bash ./scripts/verify_deployment.sh
printf '%s\n' "$HOSPITALFLOW_IMAGE" > .deploy-image
chmod 600 .deploy-image
trap - ERR
echo "Deployment healthy: ${HOSPITALFLOW_IMAGE}"
