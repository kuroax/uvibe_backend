#!/bin/sh
# Local operator harness. Docker exit evidence is collected outside all application containers.
set -eu
cd "$(dirname "$0")/.."

image=${UVIBE_VERIFICATION_IMAGE:-uvibe-durable-tests:local}
dialer=${UVIBE_FETCH_IMAGE:-uvibe-fetch-check:local}
fetch=$dialer
scenarios='success success-large redirect-denied mixed alias missing wide expired wrong oversized
    revoke watchdog attempt-expiry fetch-kill coordinator-kill crash-before-seal crash-after-seal bad-frame
    bad-size partial trailing forged cancel-ipc lost-eof cancel-dns cancel-tls cancel-connect dns-unavailable'
case "${1:-}" in
    --yt-dlp)
        fetch=${UVIBE_YT_DLP_IMAGE:-uvibe-yt-dlp-evaluation:local}
        scenarios='eval-success eval-secondary-denied eval-unknown-destination eval-redirect-denied
            eval-cross-role-redirect eval-ambiguous eval-fragmented eval-header eval-query
            eval-oversized-metadata eval-invalid-metadata eval-relative eval-chunked eval-encoded eval-fallback
            eval-revoke-metadata eval-revoke-media eval-parser-stall eval-parser-revoked
            eval-parser-silent eval-parser-cpu eval-fetch-kill eval-coordinator-kill'
        ;;
    "") ;;
    *) exit 2 ;;
esac
postgres=${UVIBE_VERIFICATION_POSTGRES_IMAGE:-postgres:18.7-trixie@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328}
marker=$(mktemp -d "${TMPDIR:-/tmp}/uvibe-fetch.XXXXXXXX")
prefix=$(basename "$marker" | tr '[:upper:].' '[:lower:]-')
network="$prefix-synthetic"
volumes="egress tls ca events trusted dbsocket request"
containers="anchor dialer tls dns unrelated db fetch coordinator"
watchdog=
cleanup() {
    result=$?
    trap - EXIT
    if [ -n "$watchdog" ]; then
        wait "$watchdog" || result=1
    fi
    for role in dns tls; do
        if [ "$(docker inspect --format '{{.State.Paused}}' "$prefix-$role" 2>/dev/null)" = true ]; then
            docker unpause "$prefix-$role" >/dev/null || result=1
        fi
    done
    for name in $containers; do
        if docker container inspect "$prefix-$name" >/dev/null 2>&1; then
            docker rm -fv "$prefix-$name" >/dev/null || result=1
        fi
    done
    for name in $volumes; do
        if docker volume inspect "$prefix-$name" >/dev/null 2>&1; then
            docker volume rm "$prefix-$name" >/dev/null || result=1
        fi
    done
    if docker network inspect "$network" >/dev/null 2>&1; then
        docker network rm "$network" >/dev/null || result=1
    fi
    rm -f "$marker/finish" "$marker/exit"
    rmdir "$marker" || result=1
    exit "$result"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

volume() {
    docker volume create --driver local --opt type=tmpfs --opt device=tmpfs \
        --opt "o=rw,noexec,nosuid,nodev,$2" "$prefix-$1" >/dev/null
}

isolated() {
    operation=$1
    shift
    docker "$operation" --pull=never --read-only --cap-drop ALL --security-opt no-new-privileges \
        --cgroupns private --cpus 1 --memory 96m --memory-swap 96m --pids-limit 16 \
        --ipc none --ulimit core=0:0 --ulimit nofile=64:64 --restart no "$@"
}

run() {
    isolated run "$@"
}

ready() {
    tries=0
    until "$@" >/dev/null 2>&1; do
        tries=$((tries + 1))
        [ "$tries" -lt 100 ] || { echo "Fixture did not become ready: $*" >&2; return 1; }
        sleep 0.2
    done
}

container_exited() {
    [ "$(docker inspect --format '{{.State.Status}}' "$1")" = exited ]
}

wait_exit() {
    if ! ready container_exited "$1"; then
        docker stop --time 2 "$1" >/dev/null
        return 1
    fi
    docker wait "$1"
}

parser_started() {
    docker logs "$fetch_id" | grep -qx "Synchronous extractor entered $mode"
}

docker image inspect "$image" "$fetch" "$dialer" >/dev/null
docker pull "$postgres" >/dev/null
volume tls "uid=10001,gid=10001,mode=0700,size=64k,nr_inodes=32"
volume ca "uid=10001,gid=10001,mode=0755,size=64k,nr_inodes=32"
volume events "uid=10001,gid=10001,mode=0770,size=64k,nr_inodes=64"
volume trusted "uid=10001,gid=10001,mode=0700,size=4m,nr_inodes=256"
docker volume create "$prefix-dbsocket" >/dev/null

docker network create --internal --ipv6 --subnet 172.30.248.0/28 \
    --subnet fd42:7576:6962:65::/64 --opt com.docker.network.bridge.gateway_mode_ipv4=isolated \
    --opt com.docker.network.bridge.gateway_mode_ipv6=isolated "$network" >/dev/null

export POSTGRES_PASSWORD=$(openssl rand -hex 24)
export UVIBE_SCOPED_PASSWORD=$(openssl rand -hex 24)
export UVIBE_SCOPED_ADMIN_DSN="host=/run/postgresql user=postgres dbname=uvibe password=$POSTGRES_PASSWORD"
export UVIBE_SCOPED_DSN="host=/run/postgresql user=uvibe_scoped_test dbname=uvibe password=$UVIBE_SCOPED_PASSWORD connect_timeout=2 options='-c statement_timeout=3500 -c lock_timeout=2500'"
py=/app/.venv/bin/python

run -d --name "$prefix-anchor" --network none \
    --mount "source=$prefix-tls,target=/tls" --mount "source=$prefix-ca,target=/ca" \
    --mount "source=$prefix-trusted,target=/trusted" --mount "source=$prefix-events,target=/events" \
    --entrypoint /usr/bin/sleep "$image" infinity >/dev/null
docker exec "$prefix-anchor" sh -ec '
    umask 077
    cd /tls
    openssl req -new -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 1 \
        -subj /CN=Uvibe-Disposable-CA -addext basicConstraints=critical,CA:TRUE \
        -keyout ca.key -out /ca/ca.pem
    chmod 0444 /ca/ca.pem
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -subj /CN=one.fetch.test \
        -addext subjectAltName=DNS:one.fetch.test,DNS:two.fetch.test,DNS:body.fetch.test,DNS:cdn.fetch.test \
        -addext extendedKeyUsage=serverAuth -keyout server.key -out server.csr
    openssl x509 -req -days 1 -copy_extensions copy -in server.csr -CA /ca/ca.pem -CAkey ca.key \
        -set_serial 1 -out server.pem
    rm ca.key server.csr
' >/dev/null 2>&1

docker run -d --pull=never --name "$prefix-db" --network "$network" --ip 172.30.248.5 \
    --memory 256m --pids-limit 64 --tmpfs /var/lib/postgresql:rw,nosuid,nodev,size=128m \
    --mount "source=$prefix-dbsocket,target=/var/run/postgresql" \
    -e POSTGRES_PASSWORD -e POSTGRES_DB=uvibe -e POSTGRES_INITDB_ARGS=--auth=scram-sha-256 \
    "$postgres" >/dev/null
ready docker exec "$prefix-db" sh -c 'test "$(head -n 1 /var/lib/postgresql/18/docker/postmaster.pid)" = 1 && pg_isready -q'
run --rm --network none --mount "source=$prefix-dbsocket,target=/run/postgresql,readonly" \
    -e UVIBE_SCOPED_ADMIN_DSN -e UVIBE_SCOPED_PASSWORD --entrypoint "$py" "$image" \
    tests/fixtures/quarantine_schema.py

run -d --name "$prefix-dns" --network "$network" --ip 172.30.248.2 --user 10006:10006 \
    --sysctl net.ipv4.ip_unprivileged_port_start=0 -e GOMAXPROCS=2 \
    --mount "type=bind,source=$(pwd -P)/docker/fetch-fixtures,target=/fixtures,readonly" \
    --entrypoint /usr/local/bin/uvibe-coredns "$image" -conf /fixtures/Corefile >/dev/null
for service in tls unrelated; do
    if [ "$service" = tls ]; then ip=3; else ip=6; fi
    ipv6=$ip
    if [ "$service" = tls ]; then ipv6=4; fi
    run -d --name "$prefix-$service" --network "$network" --ip "172.30.248.$ip" \
        --ip6 "fd42:7576:6962:65::$ipv6" --sysctl net.ipv4.ip_unprivileged_port_start=0 \
        --mount "source=$prefix-events,target=/events" --mount "source=$prefix-tls,target=/tls,readonly" \
        --entrypoint "$py" "$image" -m tests.fixtures.fetch_services "$service" >/dev/null
    ready docker exec "$prefix-anchor" test -f "/events/$service-ready"
done
run --rm --network "$network" --entrypoint "$py" "$image" -m tests.fixtures.fetch_services positive
echo "PASS live IPv4/IPv6 TCP and UDP controls and PostgreSQL TCP"

coordinator() {
    run --network none --mount "source=$prefix-trusted,target=/trusted" \
        --mount "source=$prefix-events,target=/events" \
        --mount "source=$prefix-dbsocket,target=/run/postgresql,readonly" \
        -e UVIBE_SCOPED_DSN -e UVIBE_FETCH_BOUNDARY_ID "$@"
}

for mode in $scenarios; do
    export UVIBE_FETCH_BOUNDARY_ID=$(openssl rand -hex 16)
    # Commit all three byte reservations before either execution container can dial.
    coordinator --rm --entrypoint "$py" "$image" -m tests.fixtures.verify_fetch admit "$mode"
    volume request "uid=10004,gid=10001,mode=0711,size=64k,nr_inodes=32"
    volume egress "uid=10005,gid=10001,mode=0711,size=64k,nr_inodes=32"
    dialer_id=$(isolated create --name "$prefix-dialer" \
        --label "uvibe.fetch-boundary=$UVIBE_FETCH_BOUNDARY_ID" --label uvibe.fetch-role=dialer \
        --network "$network" --user 10005:10001 \
        --mount "source=$prefix-egress,target=/run/uvibe-egress" \
        --entrypoint /usr/local/bin/python "$dialer" -m uvibe.infrastructure.fetch.egress)
    docker exec "$prefix-anchor" sh -c 'rm -f /events/http-* /events/ipc-* /events/network-connected /events/parser-stalled /events/watchdog-stopped'
    case "$mode" in
        bad-frame|bad-size|partial|trailing|forged|cancel-ipc|lost-eof)
            fetch_id=$(isolated create --name "$prefix-fetch" \
                --label "uvibe.fetch-boundary=$UVIBE_FETCH_BOUNDARY_ID" --label uvibe.fetch-role=fetch \
                --network none --user 10004:10001 \
                --mount "source=$prefix-request,target=/run/uvibe-fetch" \
                --mount "source=$prefix-events,target=/events" -e UVIBE_FETCH_BOUNDARY_ID \
                --entrypoint "$py" "$image" -m tests.fixtures.verify_fetch counterfeit "$mode")
            ;;
        *)
            fetch_id=$(isolated create --name "$prefix-fetch" \
                --label "uvibe.fetch-boundary=$UVIBE_FETCH_BOUNDARY_ID" --label uvibe.fetch-role=fetch \
                --network none --mount "source=$prefix-request,target=/run/uvibe-fetch" \
                --mount "source=$prefix-egress,target=/run/uvibe-egress,readonly" \
                --mount "source=$prefix-ca,target=/run/uvibe-trust,readonly" \
                -e UVIBE_FETCH_BOUNDARY_ID "$fetch")
            ;;
    esac
    if [ "$mode" = success ]; then
        if python3 docker/fetch-deadline.py 00000000000000000000000000000000 \
            "$fetch_id" "$dialer_id" "$marker/finish" > "$marker/exit" 2>&1; then
            echo "Accepted stale generation" >&2
            exit 1
        fi
        grep -q 'Runtime identity or restart policy changed' "$marker/exit"
    fi
    python3 docker/fetch-deadline.py "$UVIBE_FETCH_BOUNDARY_ID" "$fetch_id" "$dialer_id" \
        "$marker/finish" > "$marker/exit" &
    watchdog=$!
    ready docker exec "$dialer_id" test -S /run/uvibe-egress/dial.sock
    ready docker exec "$prefix-fetch" test -S /run/uvibe-fetch/fetch.sock
    if [ "$mode" = success ] || [ "$mode" = eval-success ]; then
        if ! docker exec -i "$prefix-fetch" /usr/local/bin/python - \
            < tests/fixtures/fetch_isolation_probe.py; then
            docker logs "$prefix-dns" >&2
            docker logs "$prefix-dialer" >&2
            exit 1
        fi
        docker exec --user 10006:10001 "$prefix-fetch" /usr/local/bin/python -c '
import socket
with socket.socket(socket.AF_UNIX) as conn:
    conn.settimeout(2)
    conn.connect("/run/uvibe-fetch/fetch.sock")
    assert conn.recv(1) == b""
'
        docker exec --user 10006:10006 "$prefix-fetch" /usr/local/bin/python -c '
import socket
with socket.socket(socket.AF_UNIX) as conn:
    try:
        conn.connect("/run/uvibe-fetch/fetch.sock")
    except PermissionError:
        pass
    else:
        raise AssertionError("socket permissions allowed unrelated UID and GID")
'
        docker exec --user 10001:10001 "$prefix-fetch" /usr/local/bin/python -c '
import socket
with socket.socket(socket.AF_UNIX) as conn:
    conn.settimeout(2)
    conn.connect("/run/uvibe-egress/dial.sock")
    assert conn.recv(1) == b""
'
        echo "PASS unauthorized Unix peers and raw egress denial"
    fi
    if [ "$mode" = dns-unavailable ]; then
        docker stop --time 1 "$prefix-dns" >/dev/null
    fi
    frozen=
    endpoint=
    tcp_state=01
    case "$mode" in
        cancel-dns) frozen=dns; endpoint=02F81EAC:0035 ;;
        cancel-tls) frozen=tls; endpoint=03F81EAC:01BB ;;
        cancel-connect)
            docker network disconnect "$network" "$prefix-tls"
            endpoint=03F81EAC:01BB
            tcp_state=02
            ;;
    esac
    if [ -n "$frozen" ]; then docker pause "$prefix-$frozen" >/dev/null; fi
    coordinator -d --init --name "$prefix-coordinator" \
        --mount "source=$prefix-request,target=/run/uvibe-fetch,readonly" \
        --entrypoint "$py" "$image" \
        -m tests.fixtures.verify_fetch attempt "$mode" >/dev/null
    case "$mode" in
        watchdog)
            ready docker exec "$prefix-anchor" test -f /events/http-started
            docker kill --signal SIGSTOP "$fetch_id" >/dev/null
            docker exec "$prefix-anchor" touch /events/watchdog-stopped
            ;;
        eval-parser-stall|eval-parser-revoked|eval-parser-silent|eval-parser-cpu)
            ready parser_started
            docker exec "$prefix-anchor" touch /events/parser-stalled
            ;;
        fetch-kill|coordinator-kill|eval-fetch-kill|eval-coordinator-kill)
            ready docker exec "$prefix-anchor" test -f /events/http-started
            role=${mode#eval-}
            docker kill "$prefix-${role%-kill}" >/dev/null
            ready docker exec "$prefix-anchor" test -f /events/http-closed
            ;;
    esac
    if [ -n "$endpoint" ]; then
        ready docker exec "$prefix-dialer" /usr/local/bin/python -c '
from pathlib import Path
import sys
assert any(row.split()[2:4] == sys.argv[1:]
           for row in Path("/proc/net/tcp").read_text().splitlines()[1:])
' "$endpoint" "$tcp_state"
        docker exec "$prefix-anchor" touch /events/network-connected
    fi
    expected=0
    case "$mode" in coordinator-kill|eval-coordinator-kill|crash-before-seal|crash-after-seal) expected=137 ;; esac
    if [ "$(wait_exit "$prefix-coordinator")" != "$expected" ]; then
        docker logs "$prefix-coordinator" >&2
        exit 1
    fi
    docker rm "$prefix-coordinator" >/dev/null
    if [ -n "$frozen" ]; then docker unpause "$prefix-$frozen" >/dev/null; fi
    # Hold the dialer until the coordinator proves reservations are still charged.
    reason=finished
    fetch_exit=0
    case "$mode" in
        watchdog|eval-parser-stall|eval-parser-revoked|eval-parser-silent)
            [ "$(docker inspect --format '{{.State.Running}}' "$fetch_id")" = true ]
            reason=deadline
            fetch_exit=137
            ;;
        fetch-kill|eval-fetch-kill|eval-parser-cpu) fetch_exit=137 ;;
    esac
    if [ "$mode" = eval-parser-stall ]; then
        docker kill --signal SIGTERM "$fetch_id" >/dev/null
    fi
    if [ "$reason" = finished ]; then
        ready container_exited "$fetch_id"
    fi
    [ "$(docker inspect --format '{{.State.Running}}' "$dialer_id")" = true ]
    coordinator --rm --entrypoint "$py" "$image" -m tests.fixtures.verify_fetch uncertain "$mode"
    if [ "$reason" = finished ]; then
        touch "$marker/finish"
    fi
    if ! wait "$watchdog"; then
        watchdog=
        docker logs "$fetch_id" >&2
        exit 1
    fi
    watchdog=
    cat "$marker/exit"
    grep -q "^generation=$UVIBE_FETCH_BOUNDARY_ID role=fetch id=$fetch_id status=exited pid=0 code=$fetch_exit oom=False " "$marker/exit"
    grep -q "^generation=$UVIBE_FETCH_BOUNDARY_ID role=dialer id=$dialer_id status=exited pid=0 code=137 oom=False " "$marker/exit"
    grep -q "^reason=$reason " "$marker/exit"
    # Keep engine evidence available until the database commit succeeds.
    coordinator --rm --entrypoint "$py" "$image" -m tests.fixtures.verify_fetch exited "$mode"
    if [ "$mode" = eval-success ]; then docker logs "$prefix-fetch"; fi
    docker rm "$prefix-fetch" "$prefix-dialer" >/dev/null
    docker volume rm "$prefix-request" "$prefix-egress" >/dev/null
    rm -f "$marker/finish" "$marker/exit"
    echo "PASS $mode with reservation retention and independent exit settlement"
done
