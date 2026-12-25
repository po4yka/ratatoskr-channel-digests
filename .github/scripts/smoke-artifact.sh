#!/usr/bin/env bash
# Starts both roles of the built image once, as `deploy/systemd/` starts them.
#
# All containers share the network of the database container. That network is internal: it has no
# route out, so no step can reach Telegram, and every address is 127.0.0.1 as in the units.
#
# usage: smoke-artifact.sh IMAGE
set -euo pipefail

image=${1:?name the image}
name=channel-digests-smoke
bin=/usr/local/bin/ratatoskr-channel-digests
work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/$name.XXXXXX")

cleanup() {
  docker rm -f "$name-api" "$name-worker" "$name-db" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null 2>&1 || true
  rm -rf -- "${work:?}"
}
trap cleanup EXIT

fail() {
  echo "::error::$1" >&2
  docker logs --tail 40 "${2:-$name-db}" >&2 || true
  exit 1
}

# One role in the network of the database, as the owner of the synthetic files. The arguments are
# those of `docker run`, then `--`, then those of the binary.
role() {
  local role=$1 options=()
  shift
  while [ "$1" != -- ]; do options+=("$1"); shift; done
  shift
  docker run --network "container:$name-db" --user "$(id -u):$(id -g)" --env-file "$work/$role.env" \
    --volume "$work/session:/session:ro" "${options[@]}" "$image" "$bin-$role" "$@"
}

# The answer to `GET /ready` on a loopback port. The image has no HTTP client, so bash speaks it.
ready() {
  docker exec "$1" bash -c \
    "exec 3<>/dev/tcp/127.0.0.1/$2 && printf 'GET /ready HTTP/1.1\r\nHost: smoke\r\nConnection: close\r\n\r\n' >&3 && cat <&3" \
    2>/dev/null || true
}

# Waits up to 60 seconds until the answer of `ready` holds the text.
wait_for() {
  local container=$1 port=$2 text=$3
  for _ in $(seq 1 60); do
    if grep -qF -- "$text" <<<"$(ready "$container" "$port")"; then return; fi
    sleep 1
  done
  fail "$container did not answer '$text' on /ready within 60 s" "$container"
}

stop() {
  docker stop -t 40 "$1" >/dev/null
  code=$(docker inspect -f '{{.State.ExitCode}}' "$1")
  [ "$code" = 0 ] || fail "$1 exited $code after SIGTERM" "$1"
}

docker network create --internal "$name" >/dev/null
docker run -d --name "$name-db" --network "$name" \
  -e POSTGRES_USER=channel_digest -e POSTGRES_PASSWORD=channel_digest -e POSTGRES_DB=channel_digest \
  postgres:17@sha256:00bac32e99d4924150fa2a55aa5ae7ef0cea493b04f9484af55219ca20152a57 >/dev/null
for _ in $(seq 1 60); do
  if docker exec "$name-db" pg_isready -h 127.0.0.1 -U channel_digest >/dev/null 2>&1; then break; fi
  sleep 1
done

mkdir "$work/session"
common='RATATOSKR__DATABASE__URL=postgres://channel_digest:channel_digest@127.0.0.1:5432/channel_digest
RATATOSKR__AUTH__SERVICE_SECRET=synthetic'
cat > "$work/api.env" <<ENV
$common
RATATOSKR__API__LISTEN_ADDRESS=127.0.0.1:8098
RATATOSKR__OPERATOR__LISTEN_ADDRESS=127.0.0.1:9469
RATATOSKR__KNOWLEDGE__BASE_URL=http://127.0.0.1:8091
RATATOSKR__KNOWLEDGE__RESULT_READER_SERVICE_SECRET=synthetic
RATATOSKR__KNOWLEDGE__CONNECT_TIMEOUT_MS=1000
RATATOSKR__KNOWLEDGE__REQUEST_TIMEOUT_MS=3000
RATATOSKR__KNOWLEDGE__MAX_RESPONSE_BYTES=65536
ENV
cat > "$work/worker.env" <<ENV
$common
RATATOSKR__OPERATOR__LISTEN_ADDRESS=127.0.0.1:9470
RATATOSKR__BUS__ENDPOINT=nats://127.0.0.1:4222
RATATOSKR__PROVIDER__API_ID=12345
RATATOSKR__PROVIDER__API_HASH=synthetic
RATATOSKR__PROVIDER__SESSION_FILE=/session/session.enc
RATATOSKR__PROVIDER__SESSION_KEY_FILE=/session/session.key
ENV

role api --rm -- check-config
role api -d --name "$name-api" -- >/dev/null
wait_for "$name-api" 9469 'HTTP/1.1 200'
stop "$name-api"
echo 'API: ready, clean stop'

if role worker --rm -- check-config 2>/dev/null; then
  fail 'the worker accepted a configuration without a session'
fi
python3 -I "$(dirname "$0")/synthetic-session.py" "$work/session"
role worker --rm -- check-config
role worker -d --name "$name-worker" -- >/dev/null
wait_for "$name-worker" 9470 'provider: unavailable'
docker logs "$name-worker" 2>&1 | grep -qF '"class":"provider_unavailable"' \
  || fail 'the worker did not log why it is not ready' "$name-worker"
stop "$name-worker"
echo 'Worker: refuses a missing session, names the unavailable provider, clean stop'
