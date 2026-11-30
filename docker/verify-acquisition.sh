#!/bin/sh
# Run only with a locally built verification image. No container can reach the Internet.
set -eu

image=${UVIBE_VERIFICATION_IMAGE:-uvibe-durable-tests:local}
marker=$(mktemp -d "${TMPDIR:-/tmp}/uvibe-acq.XXXXXXXX")
prefix=$(basename "$marker" | tr '[:upper:].' '[:lower:]-')
allowed="$prefix-allowed"
isolated="$prefix-isolated"
cleanup() {
    result=$?
    trap - EXIT
    for container in "$prefix-tls" "$prefix-allowed-service" "$prefix-denied-service"; do
        if docker container inspect "$container" >/dev/null 2>&1; then
            docker rm -f "$container" >/dev/null || result=1
        fi
    done
    for network in "$allowed" "$isolated"; do
        if docker network inspect "$network" >/dev/null 2>&1; then
            docker network rm "$network" >/dev/null || result=1
        fi
    done
    rmdir "$marker" || result=1
    exit "$result"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

docker run --rm --pull=never --name "$prefix-tls" --network none \
    --read-only --cap-drop ALL --security-opt no-new-privileges \
    --memory 256m --pids-limit 64 --tmpfs /tmp:rw,noexec,nosuid,nodev,size=32m \
    --sysctl net.ipv4.ip_unprivileged_port_start=0 \
    -e UVIBE_LOCAL_TLS_TESTS=1 --entrypoint /app/.venv/bin/python "$image" \
    -m pytest -q -p no:cacheprovider tests/integration/test_acquisition_tls.py

for network in "$allowed" "$isolated"; do
    docker network create --internal --opt com.docker.network.bridge.gateway_mode_ipv4=isolated \
        "$network" >/dev/null
done

serve() {
    docker run -d --pull=never --name "$1" --network "$2" \
        --read-only --cap-drop ALL --security-opt no-new-privileges --pids-limit 32 \
        --memory 64m --entrypoint /usr/local/bin/python "$image" -c '
import socket
with socket.socket() as listener:
    listener.bind(("0.0.0.0", 8443))
    listener.listen(4)
    while True:
        peer, _ = listener.accept()
        with peer:
            peer.sendall(b"uvibe-local-probe\n")
' >/dev/null
    docker inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"
}

allowed_ip=$(serve "$prefix-allowed-service" "$allowed")
denied_ip=$(serve "$prefix-denied-service" "$isolated")

probe() {
    network=$1
    shift
    docker run --rm -i --pull=never --network "$network" --read-only --cap-drop ALL \
        --security-opt no-new-privileges --pids-limit 32 --memory 64m \
        --entrypoint /usr/local/bin/python "$image" - "$@" <<'PY'
import ipaddress
import socket
import sys
import time
from pathlib import Path

routes = Path("/proc/net/route").read_text().splitlines()[1:]
assert not any(line.split()[1] == "00000000" for line in routes)
ipv6_routes = Path("/proc/net/ipv6_route")
if ipv6_routes.exists():
    for route in ipv6_routes.read_text().splitlines():
        destination, prefix, _, _, _, _, _, _, flags, _ = route.split()
        assert not (int(flags, 16) & 1 and destination == "0" * 32 and prefix == "00")

def connect(address):
    numeric = str(ipaddress.IPv4Address(address))
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.4)
        sock.connect((numeric, 8443))
        with sock.makefile("rb") as response:
            return response.read(18)

deadline = time.monotonic() + 5
while True:
    try:
        assert connect(sys.argv[1]) == b"uvibe-local-probe\n"
        break
    except ConnectionRefusedError:
        if time.monotonic() >= deadline:
            raise
        time.sleep(0.05)
if len(sys.argv) == 3:
    try:
        connect(sys.argv[2])
    except (TimeoutError, OSError) as exc:
        assert not isinstance(exc, ConnectionRefusedError), "denial target is not listening"
        print(f"PASS: approved service reached and unrelated live service denied ({type(exc).__name__})")
    else:
        raise AssertionError("unrelated service reachable across isolated bridges")
else:
    print("PASS: denial service is listening and reachable on its own network")
PY
}

probe "$isolated" "$denied_ip"
probe "$allowed" "$allowed_ip" "$denied_ip"
