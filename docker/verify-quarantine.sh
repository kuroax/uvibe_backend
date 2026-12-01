#!/bin/sh
# Disposable DB over a shared Unix socket. HTTPS uses only loopback in the test container.
set -eu

image=${UVIBE_VERIFICATION_IMAGE:-uvibe-durable-tests:local}
postgres=${UVIBE_VERIFICATION_POSTGRES_IMAGE:-postgres:18.7-trixie@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328}
marker=$(mktemp -d "${TMPDIR:-/tmp}/uvibe-quarantine.XXXXXXXX")
prefix=$(basename "$marker" | tr '[:upper:].' '[:lower:]-')
cleanup() {
    result=$?
    trap - EXIT
    for container in "$prefix-tests" "$prefix-init" "$prefix-db"; do
        if docker container inspect "$container" >/dev/null 2>&1; then
            docker rm -fv "$container" >/dev/null || result=1
        fi
    done
    if docker volume inspect "$prefix-socket" >/dev/null 2>&1; then
        docker volume rm "$prefix-socket" >/dev/null || result=1
    fi
    rmdir "$marker" || result=1
    exit "$result"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

export POSTGRES_PASSWORD=$(openssl rand -hex 24)
export UVIBE_IMPORT_TEST_PASSWORD=$(openssl rand -hex 24)
export UVIBE_SCOPED_PASSWORD=$(openssl rand -hex 24)
export UVIBE_SCOPED_ADMIN_DSN="host=/run/postgresql user=postgres dbname=uvibe password=$POSTGRES_PASSWORD"
export UVIBE_SCOPED_DSN="host=/run/postgresql user=uvibe_scoped_test dbname=uvibe password=$UVIBE_SCOPED_PASSWORD connect_timeout=2 options='-c statement_timeout=3500 -c lock_timeout=2500 -c idle_in_transaction_session_timeout=5000'"

export UVIBE_OWNED_IMPORT_DSN="host=/run/postgresql user=uvibe_import dbname=uvibe password=$UVIBE_IMPORT_TEST_PASSWORD connect_timeout=2 options='-c statement_timeout=3500 -c lock_timeout=2500'"

docker volume create "$prefix-socket" >/dev/null
docker run -d --pull=never --name "$prefix-db" --network none     --memory 256m --pids-limit 64     --tmpfs /var/lib/postgresql:rw,nosuid,nodev,size=128m     --mount "source=$prefix-socket,target=/var/run/postgresql"     -e POSTGRES_PASSWORD -e POSTGRES_DB=uvibe -e POSTGRES_INITDB_ARGS=--auth-local=scram-sha-256 "$postgres"     -c listen_addresses='' >/dev/null

tries=0
until docker exec "$prefix-db" pg_isready -q -U postgres -d uvibe     && docker exec "$prefix-db" test -f /var/lib/postgresql/18/docker/postmaster.pid     && docker exec "$prefix-db" sh -c 'test "$(head -n 1 /var/lib/postgresql/18/docker/postmaster.pid)" = 1'; do
    tries=$((tries + 1))
    if [ "$tries" -ge 45 ]; then
        docker logs "$prefix-db" >&2
        exit 1
    fi
    sleep 1
done

verify() {
    name=$1
    shift
    docker run --rm --pull=never --name "$prefix-$name" --network none         --read-only --cap-drop ALL --security-opt no-new-privileges         --memory 256m --pids-limit 64 --cpus 1         --tmpfs /tmp:rw,noexec,nosuid,nodev,size=32m         --sysctl net.ipv4.ip_unprivileged_port_start=0         --mount "source=$prefix-socket,target=/run/postgresql,readonly"         "$@"
}

verify init -e UVIBE_IMPORT_TEST_PASSWORD -e UVIBE_SCOPED_ADMIN_DSN -e UVIBE_SCOPED_PASSWORD     --entrypoint /app/.venv/bin/python "$image" tests/fixtures/quarantine_schema.py
verify tests -e UVIBE_OWNED_IMPORT_DSN -e UVIBE_SCOPED_DSN -e UVIBE_LOCAL_TLS_TESTS=1     --entrypoint /app/.venv/bin/python "$image"     -m pytest -q -p no:cacheprovider tests/integration/test_scoped_acquisition.py tests/integration/test_owned_import.py
