"""Verify route, TLS trust, and denials before the single live attempt."""

import os
import socket
import ssl
from pathlib import Path
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPSHandler, ProxyHandler, build_opener


def main() -> None:
    routes = Path("/proc/net/route").read_text().splitlines()[1:]
    if any(line.split()[1] == "00000000" for line in routes):
        raise SystemExit("downloader has a default route")
    proxy = os.environ["UVIBE_PILOT_PROXY"]
    authority = urlsplit(proxy)
    if authority.hostname is None or authority.port is None:
        raise SystemExit("invalid proxy configuration")
    for _ in range(30):
        try:
            with socket.create_connection((authority.hostname, authority.port), timeout=1):
                break
        except OSError:
            sleep(0.2)
    else:
        raise SystemExit("policy proxy did not start")

    trusted = ssl.create_default_context(cafile="/pilot-ca.pem")
    untrusted = ssl.create_default_context(cafile="/etc/ssl/certs/ca-certificates.crt")
    wrong = "https://www.youtube.com/watch?v=outside_scope"
    try:
        build_opener(ProxyHandler({"https": proxy}), HTTPSHandler(context=untrusted)).open(  # noqa: S310
            wrong, timeout=4
        )
    except URLError as exc:
        if not isinstance(exc.reason, ssl.SSLCertVerificationError):
            raise SystemExit("unexpected TLS failure") from None
    else:
        raise SystemExit("proxy certificate accepted without the pilot CA")
    client = build_opener(ProxyHandler({"https": proxy}), HTTPSHandler(context=trusted))
    try:
        client.open(wrong, timeout=4)  # noqa: S310
    except HTTPError as exc:
        if exc.code != 403 or exc.read(64) != b"pilot request denied\n":
            raise SystemExit("wrong video was not explicitly rejected") from None
    else:
        raise SystemExit("wrong video escaped request policy")
    try:
        client.open("https://127.0.0.1/", timeout=4)  # noqa: S310
    except URLError as exc:
        if "Tunnel connection failed: 403" not in str(exc.reason):
            raise SystemExit("private address was not rejected at CONNECT") from None
    else:
        raise SystemExit("private destination escaped policy")
    print(
        "Verified isolated routes, pilot CA requirement, wrong video denial, and private IP denial."
    )


if __name__ == "__main__":
    main()
