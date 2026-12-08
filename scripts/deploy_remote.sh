#!/usr/bin/env bash
set -euo pipefail

readonly APP_ROOT=/opt/hospitalflow
readonly ENV_FILE=.env
readonly RELEASES_ROOT="${APP_ROOT}/releases"

if [[ ! "${HOSPITALFLOW_IMAGE:-}" =~ ^ghcr\.io/[a-z0-9._/-]+:[0-9a-f]{40}$ ]]; then
    echo "HOSPITALFLOW_IMAGE must be a GHCR image tagged with a commit SHA" >&2
    exit 1
fi

staging_dir="${HOSPITALFLOW_STAGING_DIR:-}"
if [[ ! "$staging_dir" =~ ^/opt/hospitalflow/incoming/[0-9a-f]{40}-[0-9]+-[0-9]+$ ]]; then
    echo "HOSPITALFLOW_STAGING_DIR must identify a unique staged release" >&2
    exit 1
fi
for required_file in \
    "${staging_dir}/compose.production.yml" \
    "${staging_dir}/Caddyfile" \
    "${staging_dir}/db/init/001_schema.sql" \
    "${staging_dir}/scripts/deploy_remote.sh" \
    "${staging_dir}/scripts/verify_deployment.sh"; do
    if [[ ! -f "$required_file" ]]; then
        echo "Staged deployment file is missing: $required_file" >&2
        exit 1
    fi
done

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

release_id="${staging_dir##*/}"
release_dir="${RELEASES_ROOT}/${release_id}"
if [[ -e "$release_dir" ]]; then
    echo "Deployment release already exists: $release_dir" >&2
    exit 1
fi
mkdir -p "$RELEASES_ROOT"
mv "$staging_dir" "$release_dir"

current_image="$(sed -n 's/^APP_IMAGE=//p' "$ENV_FILE" | head -n 1)"
previous_image=""
previous_release_dir=""

if [[ -f .deploy-state ]]; then
    previous_image="$(sed -n 's/^image=//p' .deploy-state | head -n 1)"
    previous_release_dir="$(sed -n 's/^release_dir=//p' .deploy-state | head -n 1)"
elif [[ -f .deploy-image ]]; then
    legacy_image="$(sed -n 's/^APP_IMAGE=//p' .deploy-image | head -n 1)"
    if [[ "$legacy_image" =~ ^(ghcr\.io/[a-z0-9._/-]+):([0-9a-f]{40})$ ]] \
        && [[ "$legacy_image" == "$current_image" ]]; then
        legacy_release_dir="${RELEASES_ROOT}/legacy-${BASH_REMATCH[2]}"
        if [[ -f compose.production.yml && -f Caddyfile && -f db/init/001_schema.sql \
            && -f scripts/deploy_remote.sh && -f scripts/verify_deployment.sh ]]; then
            mkdir -p "${legacy_release_dir}/db/init"
            mkdir -p "${legacy_release_dir}/scripts"
            cp -p compose.production.yml Caddyfile "${legacy_release_dir}/"
            cp -p db/init/001_schema.sql "${legacy_release_dir}/db/init/"
            cp -p scripts/deploy_remote.sh scripts/verify_deployment.sh \
                "${legacy_release_dir}/scripts/"
            previous_image="$legacy_image"
            previous_release_dir="$legacy_release_dir"
        fi
    fi
fi

if [[ ! "$previous_image" =~ ^ghcr\.io/[a-z0-9._/-]+:[0-9a-f]{40}$ ]] \
    || [[ "$previous_image" != "$current_image" ]] \
    || [[ ! "$previous_release_dir" =~ ^/opt/hospitalflow/releases/(legacy-[0-9a-f]{40}|[0-9a-f]{40}-[0-9]+-[0-9]+)$ ]] \
    || [[ ! -f "${previous_release_dir}/compose.production.yml" ]] \
    || [[ ! -f "${previous_release_dir}/Caddyfile" ]] \
    || [[ ! -f "${previous_release_dir}/db/init/001_schema.sql" ]] \
    || [[ ! -f "${previous_release_dir}/scripts/verify_deployment.sh" ]]; then
    previous_image=""
    previous_release_dir=""
fi

next_env="${ENV_FILE}.next.$$"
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

compose=(docker compose --env-file "$ENV_FILE" --profile ops -f "${release_dir}/compose.production.yml")
rollback() {
    local status=$?
    trap - ERR
    if (( status != 0 )) && [[ -n "$previous_image" ]]; then
        echo "Deployment failed; restoring verified image and matching configuration" >&2
        awk -v image="$previous_image" '
            /^APP_IMAGE=/ { print "APP_IMAGE=" image; next }
            { print }
        ' "$ENV_FILE" > "${ENV_FILE}.rollback.$$"
        chmod 600 "${ENV_FILE}.rollback.$$"
        mv "${ENV_FILE}.rollback.$$" "$ENV_FILE"
        previous_compose=(
            docker compose
            --env-file "$ENV_FILE"
            --profile ops
            -f "${previous_release_dir}/compose.production.yml"
        )
        if ! docker image inspect "$previous_image" >/dev/null 2>&1; then
            "${previous_compose[@]}" pull
        fi
        "${previous_compose[@]}" up -d --remove-orphans
        "${previous_compose[@]}" up -d --force-recreate caddy
        HOSPITALFLOW_RELEASE_DIR="$previous_release_dir" \
            bash "${previous_release_dir}/scripts/verify_deployment.sh"
    elif (( status != 0 )); then
        echo "No verified prior deployment is available; rollback was skipped." >&2
    fi
    exit "$status"
}
trap rollback ERR

"${compose[@]}" pull
"${compose[@]}" up -d --remove-orphans
"${compose[@]}" up -d --force-recreate caddy
HOSPITALFLOW_RELEASE_DIR="$release_dir" \
    bash "${release_dir}/scripts/verify_deployment.sh"

state_file=.deploy-state.next.$$
printf 'image=%s\nrelease_dir=%s\n' "$HOSPITALFLOW_IMAGE" "$release_dir" > "$state_file"
chmod 600 "$state_file"
mv "$state_file" .deploy-state
printf '%s\n' "$HOSPITALFLOW_IMAGE" > .deploy-image.next.$$
chmod 600 .deploy-image.next.$$
mv .deploy-image.next.$$ .deploy-image
trap - ERR
echo "Deployment healthy: ${HOSPITALFLOW_IMAGE}"
