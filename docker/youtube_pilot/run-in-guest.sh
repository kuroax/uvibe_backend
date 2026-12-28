#!/bin/sh
set -eu
umask 077

authenticated=0
if [ "${1:-}" = --session-stdin ]; then
    printf '%s\n' 'This launcher requires a credential-free reviewed grant.' >&2
    exit 64
fi
handoff=0
case "$#:${1:-}" in
    0:)
        reviewed_grant=${UVIBE_PILOT_GRANT_FILE:?Set the absolute path to a reviewed pilot attempt grant}
        case "$reviewed_grant" in
            /*) test -f "$reviewed_grant" && test ! -L "$reviewed_grant" ;;
            *) exit 64 ;;
        esac ;;
    1:--handoff)
        handoff=1
        # Keep the handoff stream distinct from launcher diagnostics.
        exec 3>&1 1>&2 ;;
    *) exit 64 ;;
esac

test "$(hostname)" = uvibe-pilot
test "$(uname -m)" = aarch64
test -z "$(findmnt -rn -t vmhgfs,fuse.vmhgfs-fuse -o TARGET)"
unset DOCKER_HOST DOCKER_CONTEXT
if [ -z "${HOME:-}" ]; then
    HOME=$(getent passwd "$(id -u)" | cut -d: -f6)
    test -n "$HOME"
    export HOME
fi
test "$(docker context show)" = default
pilot_scripts=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
pilot_pythonpath=$(CDPATH='' cd -- "$pilot_scripts/../../src" && pwd)

root=$(mktemp -d "$HOME/uvibe-pilot.XXXXXXXX")
attempt=$(basename "$root")
network="$attempt-private"
proxy_id=
job_id=
network_created=
mounted=
exit_container() {
    test -n "$1" || return 0
    owner=$(docker inspect -f '{{index .Config.Labels "uvibe.pilot"}}' "$1") || return 1
    test "$owner" = "$attempt" || return 1
    running=$(docker inspect -f '{{.State.Running}}' "$1") || return 1
    case "$running" in
        true) timeout 8 docker kill --signal=KILL "$1" >/dev/null || return 1 ;;
        false) ;;
        *) return 1 ;;
    esac
    stopped=$(docker inspect -f '{{.State.Running}} {{.State.Pid}} {{.RestartCount}}' "$1") ||
        return 1
    test "$stopped" = 'false 0 0' || return 1
    docker rm -v "$1" >/dev/null
}
cleanup() {
    code=$?
    trap - EXIT HUP INT TERM
    cleanup_failed=
    exit_container "$job_id" || cleanup_failed=yes
    exit_container "$proxy_id" || cleanup_failed=yes
    if [ -n "$network_created" ]; then
        if owner=$(docker network inspect -f '{{index .Labels "uvibe.pilot"}}' "$network") &&
            [ "$owner" = "$attempt" ]; then
            docker network rm "$network" >/dev/null || cleanup_failed=yes
        else
            cleanup_failed=yes
        fi
    fi
    for path in $mounted; do
        sudo umount "$path" || cleanup_failed=yes
    done
    if [ -n "${grant_file:-}" ]; then
        rm -f "$grant_file" || cleanup_failed=yes
    fi
    if [ "${handoff:-0}" = 1 ] && [ -z "$cleanup_failed" ]; then
        for name in acquired claim admitted ca; do
            if [ -d "$root/$name" ]; then
                rmdir "$root/$name" || cleanup_failed=yes
            fi
        done
        rmdir "$root" || cleanup_failed=yes
    fi
    if [ -z "$cleanup_failed" ]; then
        printf '%s\n' 'Pilot containers exited and scratch mounts were removed.'
    else
        printf '%s\n' 'Unable to establish complete pilot teardown.' >&2
        code=1
    fi
    exit "$code"
}
trap cleanup EXIT
trap 'exit 130' HUP INT TERM

scratch() {
    mkdir "$root/$1"
    sudo mount -t tmpfs -o "size=$2,nr_inodes=24,mode=0700,uid=$3,gid=$3,nosuid,nodev,noexec" \
        tmpfs "$root/$1"
    mounted="$root/$1 $mounted"
}
grant_file="$root/grant.json"
if [ "$handoff" = 1 ]; then
    PYTHONPATH="$pilot_pythonpath" python3 "$pilot_scripts/seal.py" prepare-handoff >"$grant_file"
else
    PYTHONPATH="$pilot_pythonpath" python3 "$pilot_scripts/seal.py" \
        prepare-legacy "$reviewed_grant" >"$grant_file"
fi
chmod 0444 "$grant_file"

scratch acquired 34m 10005
scratch claim 128k 10006
scratch admitted 34m 10005
if [ "$handoff" = 0 ]; then
    scratch output 34m 10005
fi
scratch ca 512k "$(id -u)"

openssl req -new -x509 -newkey rsa:3072 -noenc -days 1 -subj "/CN=Uvibe pilot $attempt" \
    -addext 'basicConstraints=critical,CA:TRUE,pathlen:0' -addext 'keyUsage=critical,keyCertSign,cRLSign' \
    -keyout "$root/ca/key.pem" -out "$root/ca/public.pem" 2>/dev/null
cat "$root/ca/key.pem" "$root/ca/public.pem" >"$root/ca/mitmproxy-ca.pem"
sudo chown 10006:10006 "$root/ca/mitmproxy-ca.pem" "$root/ca"
sudo chmod 0444 "$root/ca/public.pem"
docker network create --internal --subnet 172.29.251.0/28 \
    --label "uvibe.pilot=$attempt" --opt com.docker.network.bridge.gateway_mode_ipv4=isolated \
    "$network" >/dev/null
network_created=yes

create() {
    docker create --pull=never --restart=no --read-only --cap-drop ALL \
        --security-opt no-new-privileges --pids-limit 64 --cpus 1 \
        --memory 512m --memory-swap 512m --ulimit nofile=128:128 \
        --ulimit core=0:0 --ulimit fsize=33554432:33554432 --log-driver none \
        --label "uvibe.pilot=$attempt" "$@"
}
start_proxy() {
    proxy_id=$(create --log-driver "$1" --env "UVIBE_PILOT_TRACE=$2" \
        --mount "type=bind,source=$grant_file,target=/pilot-grant.json,readonly" \
        --env UVIBE_PILOT_GRANT_FILE=/pilot-grant.json \
        --network "$network" --ip 172.29.251.2 \
        --mount "type=bind,source=$root/ca,target=/pilot-ca" \
        --mount "type=bind,source=$root/claim,target=/claim" \
        --tmpfs /tmp:rw,nosuid,nodev,noexec,size=8m \
        --tmpfs /home/mitmproxy/.mitmproxy:rw,nosuid,nodev,noexec,size=64k \
        uvibe-pilot-egress:local -s /app/pilot/egress.py \
        --mode regular --listen-host 172.29.251.2 --listen-port 8080 \
        --set confdir=/pilot-ca --set connection_strategy=lazy \
        --set ssl_insecure=false --set upstream_cert=false --set rawtcp=false \
        --set http2=false --set http3=false --set websocket=false --set onboarding=false \
        --set body_size_limit=32m --set flow_detail=0 --set termlog_verbosity=error)
    docker network connect --gw-priority 1 bridge "$proxy_id"
    docker start "$proxy_id" >/dev/null
}
wait_for_proxy() {
    {
        timeout --signal=KILL 10 sh -c '
            proxy=$1
            running() {
                state=$(docker inspect -f "{{.State.Running}}" "$proxy") &&
                    [ "$state" = true ]
            }
            while running; do
                if docker exec "$proxy" sh -c "$2"; then
                    running
                    exit "$?"
                fi
                sleep 0.2
            done
            exit 1
        ' pilot-proxy "$proxy_id" '
            # 172.29.251.2:8080 in Linux /proc/net/tcp format. 0A means LISTEN.
            test -f /tmp/uvibe-pilot-ready &&
                grep -Eq "^ *[0-9]+: +02FB1DAC:1F90 +[^ ]+ +0A " /proc/net/tcp
        '
    } 2>/dev/null
}
create_downloader() {
    auth=$1
    shift
    create -i --network "$network" --ip 172.29.251.3 --dns 127.0.0.1 \
        --mount "type=bind,source=$root/acquired,target=/acquired" \
        --mount "type=bind,source=$root/ca/public.pem,target=/pilot-ca.pem,readonly" \
        --tmpfs /scratch:rw,nosuid,nodev,noexec,size=16m,uid=10005,gid=10005,mode=0700 \
        --env SSL_CERT_FILE=/pilot-ca.pem --env UVIBE_PILOT_PROXY=http://172.29.251.2:8080 \
        --mount "type=bind,source=$grant_file,target=/pilot-grant.json,readonly" \
        --env UVIBE_PILOT_GRANT_FILE=/pilot-grant.json \
        uvibe-pilot-acquisition:local "$@"
}
run_job() {
    status=0
    state=
    started=$(date +%s) || return 1
    if [ "${1:-0}" = 1 ]; then
        # Stream the session directly to the downloader. Suppress raw process diagnostics.
        timeout 100 docker start -a -i "$job_id" >/dev/null 2>&1 || status=$?
    else
        timeout 100 docker start -a "$job_id" || status=$?
    fi
    state=$(docker inspect -f '{{.State.ExitCode}} {{.State.OOMKilled}}' "$job_id") || return 1
    finished=$(date +%s) || return 1
    printf 'Stage exit code and OOM status: %s, elapsed seconds: %s\n' \
        "$state" "$((finished - started))"
    test "$status" = 0 && test "$state" = '0 false' || return 1
    exit_container "$job_id" || return 1
    job_id=
}

acquisition_failure() {
    if [ "$status" = 124 ]; then
        printf '%s\n' acquisition_deadline_exceeded
        return
    fi
    case "$state" in
        *' true') printf '%s\n' acquisition_memory_exhausted; return ;;
        '153 false') printf '%s\n' acquisition_file_limit_exceeded; return ;;
        '65 false') printf '%s\n' invalid_session_input; return ;;
        '0 false'|'') printf '%s\n' local_launcher_failure; return ;;
    esac
    if sudo test -f "$root/claim/failure-code"; then
        proxy_failure=$(sudo head -c 80 "$root/claim/failure-code") || return 1
        case "$proxy_failure" in
            provider_denial_login_required|provider_denial_age_check_required|\
            provider_denial_content_check_required|provider_denial_unplayable|\
            provider_authentication_required|provider_denial_http|provider_rate_limited|\
            provider_error|provider_offline|player_response_byte_limit|malformed_player_json|\
            invalid_player_response|missing_playback_status|invalid_playback_status_type|\
            unknown_playback_status|invalid_player_video|invalid_player_formats|\
            local_egress_denied|local_redirect_denied|upstream_transport_failure|\
            unexpected_media_response)
                printf '%s\n' "$proxy_failure"
                return ;;
        esac
    fi
    printf '%s\n' extractor_failure
}

start_proxy local 0
job_id=$(create_downloader 0 /usr/local/bin/python /app/pilot/probe.py)
if ! run_job; then
    printf '%s\n' 'Acquisition result local_proxy_preflight_failed'
    docker inspect -f 'Preflight proxy state: {{.State.Status}} {{.State.ExitCode}}' "$proxy_id"
    exit 1
fi
exit_container "$proxy_id"
proxy_id=

start_proxy none 1 "$authenticated"
if ! wait_for_proxy; then
    printf '%s\n' 'Acquisition result local_proxy_failure'
    exit 1
fi
job_id=$(create_downloader "$authenticated")
printf '%s\n' 'Starting one controlled acquisition.'
if ! run_job "$authenticated"; then
    failure=$(acquisition_failure) || failure=local_launcher_failure
    printf 'Acquisition result %s\n' "$failure"
    if sudo test -f "$root/claim/events"; then
        sudo cat "$root/claim/events"
    fi
    exit 1
fi
proxy_running=$(docker inspect -f '{{.State.Running}}' "$proxy_id")
if [ "$proxy_running" != true ]; then
    printf '%s\n' 'Acquisition result local_proxy_failure'
    exit 1
fi
exit_container "$proxy_id"
proxy_id=
sudo cat "$root/claim/events"

if [ "$handoff" = 1 ]; then
    sudo env "PYTHONPATH=$pilot_pythonpath" python3 "$pilot_scripts/seal.py" \
        handoff "$root" "$grant_file" >&3 3>&-
    exit
fi

sudo env "PYTHONPATH=$pilot_pythonpath" python3 "$pilot_scripts/seal.py" seal "$root" "$grant_file"
for mode in convert verify; do
    if [ "$mode" = convert ]; then
        output_mount="type=bind,source=$root/output,target=/output"
    else
        output_mount="type=bind,source=$root/output,target=/output,readonly"
    fi
    job_id=$(create --network none --user 10005:10005 \
        --mount "$output_mount" --mount "type=bind,source=$root/admitted,target=/admitted,readonly" \
        --mount "type=bind,source=$pilot_scripts/media.py,target=/pilot.py,readonly" \
        --entrypoint /usr/local/bin/python uvibe-pilot-executor:local /pilot.py "$mode")
    run_job
done
result="$HOME/result"
if [ ! -d "$result" ]; then
    mkdir -m 0700 -- "$result" || test -d "$result"
fi
sudo env "PYTHONPATH=$pilot_pythonpath" python3 "$pilot_scripts/seal.py" \
    publish "$root" "$result" "$(id -u)" "$(id -g)"
