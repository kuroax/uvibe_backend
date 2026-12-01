"""Disposable TLS and unrelated TCP/UDP listeners for the local Docker verification."""

import asyncio
import json
import os
import secrets
import socket
import ssl
import sys
import wave
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path

from tests.fixtures import vimeo_api
from tests.fixtures.vimeo_download import API, CDN, DOWNLOAD, IDS, METADATA_BYTES

BODY = bytes(range(256)) * 256
EVENTS = Path("/events")
MP4_FIXTURE = Path("/opt/uvibe/fixtures/av-mp4.mp4")


def wav_fixture() -> bytes:
    stream = BytesIO()
    with wave.open(stream, "wb") as wav:
        wav.setparams((1, 2, 8000, 0, "NONE", "not compressed"))
        wav.writeframes(bytes(range(32)) * 20)
    return stream.getvalue()


WAV = wav_fixture()


def redirect(location: str) -> bytes:
    return f"HTTP/1.1 302 Found\r\nContent-Length: 0\r\nLocation: {location}\r\n\r\n".encode()


def reply(body: bytes) -> bytes:
    return f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body


async def stalled(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, json_response: bool = False
) -> None:
    content_type = b"Content-Type: application/json\r\n" if json_response else b""
    writer.write(b"HTTP/1.1 200 OK\r\n" + content_type + b"Content-Length: 100\r\n\r\nx")
    await writer.drain()
    (EVENTS / "http-started").touch()
    try:
        assert await asyncio.wait_for(reader.read(1), 8) == b""
    finally:
        (EVENTS / "http-closed").touch()


async def evaluation(headers: bytes, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    # The HTTPS fixture accepts exactly the request shape emitted by the Uvibe transport.
    request, host_header, close, encoding, _, _ = headers.split(b"\r\n")
    method, target, version = request.decode("ascii").split()
    assert method == "GET" and version == "HTTP/1.1"
    assert close == b"Connection: close" and encoding == b"Accept-Encoding: identity"
    host = host_header.decode("ascii").removeprefix("Host: ")
    source = target.removeprefix("/media/")
    assert target == f"/media/{source}" and source.startswith("eval-")
    role = host.split(".")[0]
    assert role in {"one", "two", "body", "cdn"}
    with (EVENTS / f"http-{role}").open("ab") as evidence:
        evidence.write(b"x")
    if role == "one":
        details = f"https://two.fetch.test{target}"
        if source == "eval-unknown-destination":
            details = f"https://unrelated.fetch.test{target}"
        writer.write(reply(json.dumps({"details": details}).encode()))
    elif role == "two":
        if source == "eval-revoke-metadata":
            await stalled(reader, writer)
            return
        if source == "eval-oversized-metadata":
            writer.write(reply(b" " * 4097))
            return
        if source == "eval-invalid-metadata":
            writer.write(reply(b"[2]"))
            return
        if source == "eval-relative":
            writer.write(redirect(target))
            return
        if source == "eval-chunked":
            writer.write(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n")
            return
        if source == "eval-encoded":
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 1\r\n\r\nx")
            return
        fmt = {"url": f"https://body.fetch.test{target}", "ext": "wav", "protocol": "https"}
        # Intentionally different from measured WAV size and duration.
        fmt["filesize"] = 1
        doc = {"id": source, "duration": 3.25, "formats": [fmt]}
        if source == "eval-ambiguous":
            doc["formats"].append(fmt)
        elif source == "eval-fragmented":
            fmt["protocol"] = "m3u8_native"
        elif source == "eval-header":
            fmt["http_headers"] = {"Range": "bytes=0-10"}
        elif source == "eval-query":
            fmt["url"] += "?x=1"
        writer.write(reply(json.dumps(doc).encode()))
    elif role == "body":
        if source in {"eval-revoke-media", "eval-fetch-kill", "eval-coordinator-kill"}:
            await stalled(reader, writer)
        elif source == "eval-cross-role-redirect":
            writer.write(redirect(f"https://two.fetch.test{target}"))
        else:
            writer.write(redirect(f"https://cdn.fetch.test{target}"))
    else:
        writer.write(reply(WAV))


def vimeo_download(headers: bytes) -> bytes:
    request, authority, close, encoding, _, _ = headers.split(b"\r\n")
    method, target, version = request.decode("ascii").split()
    assert method == "GET" and version == "HTTP/1.1"
    assert close == b"Connection: close" and encoding == b"Accept-Encoding: identity"
    host = authority.decode("ascii").removeprefix("Host: ")
    mode = next(mode for mode, identity in IDS.items() if target == f"/videos/{identity}")
    assert host in {API, DOWNLOAD, CDN}
    with (EVENTS / f"http-{host.split('.')[0]}").open("ab") as evidence:
        evidence.write(b"x")
    if host == DOWNLOAD:
        redirect_host = API if mode == "vimeo-redirect-denied" else CDN
        return redirect(f"https://{redirect_host}{target}")
    if host == CDN:
        return reply(BODY + b"x" if mode == "vimeo-media-limit" else MP4_FIXTURE.read_bytes())
    if mode == "vimeo-secondary-denied":
        return redirect(f"https://{DOWNLOAD}{target}")
    if mode == "vimeo-metadata-limit":
        return reply(b" " * (METADATA_BYTES + 1))
    link = f"https://{DOWNLOAD}{target}"
    if mode == "vimeo-wrong-resource":
        link = f"https://{DOWNLOAD}/videos/1"
    elif mode == "vimeo-query-denied":
        link += "?unapproved=1"
    now = datetime.now(UTC)
    expiry = now + timedelta(minutes=-1 if mode == "vimeo-expired" else 1)
    document = {
        "uri": "/videos/1" if mode == "vimeo-wrong-id" else target,
        "download": [
            {
                "link": link,
                "type": "video/mp4",
                "size": MP4_FIXTURE.stat().st_size,
                "expires": expiry.isoformat(),
            }
        ],
    }
    return reply(json.dumps(document).encode())


def record_http_role(role: str) -> None:
    with (EVENTS / f"http-{role}").open("ab") as evidence:
        evidence.write(b"x")


def metadata_reply(body: bytes) -> bytes:
    return reply(body).replace(b"\r\n", b"\r\nContent-Type: application/json\r\n", 1)


async def signed_vimeo_metadata(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        wire = await reader.readuntil(b"\r\n\r\n")
        request, host, close, encoding, accept, authorization, _, _ = wire.split(b"\r\n")
        assert host == b"Host: api.fetch.test"
        assert close == b"Connection: close" and encoding == b"Accept-Encoding: identity"
        assert accept == b"Accept: application/vnd.vimeo.video+json;version=3.4"
        assert authorization == b"Authorization: Bearer " + vimeo_api.SECRET.read_bytes()
        method, target, version = request.decode("ascii").split()
        assert method == "GET" and version == "HTTP/1.1"
        path, _, query = target.partition("?")
        assert query == "fields=uri,user.uri,uses_drm,download"
        mode = next(
            name for name, video_id in vimeo_api.IDS.items() if path == f"/videos/{video_id}"
        )
        record_http_role("api")
        if mode == "vimeo-api-revoke":
            await stalled(reader, writer, json_response=True)
            return
        routes = vimeo_api.policy(vimeo_api.IDS[mode])
        link = f"https://{routes.download.hostname}{vimeo_api.signed_target(routes.download)}"
        if mode == "vimeo-api-metadata-redirect":
            writer.write(redirect(link))
        elif mode == "vimeo-api-rate-limited":
            writer.write(b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\n\r\n")
        elif mode == "vimeo-api-metadata-limit":
            writer.write(metadata_reply(b" " * 4097))
        elif mode == "vimeo-api-metadata-chunked":
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n"
            )
        else:
            if mode == "vimeo-api-changed-query":
                link += "&sig=injected"
            elif mode == "vimeo-api-changed-path":
                link = link.replace(".mp4", "-other.mp4")
            entry = {
                "link": link,
                "type": "video/mp4",
                "size": 42000,
                "quality": "sd",
                "width": 160,
                "height": 96,
                "expires": (
                    datetime.now(UTC) + timedelta(minutes=-1 if mode == "vimeo-api-expired" else 1)
                ).isoformat(),
            }
            if mode == "vimeo-api-stream":
                entry["rendition"] = "adaptive"
            document = {
                "uri": "/videos/999" if mode == "vimeo-api-wrong-video" else path,
                "user": {
                    "uri": "/users/999"
                    if mode == "vimeo-api-wrong-owner"
                    else f"/users/{vimeo_api.OWNER}",
                },
                "uses_drm": mode == "vimeo-api-drm",
                "download": [entry, entry] if mode == "vimeo-api-ambiguous" else [entry],
            }
            writer.write(metadata_reply(json.dumps(document).encode()))
        await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()


async def signed_vimeo_media(
    headers: bytes, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    request, authority, close, encoding, _, _ = headers.split(b"\r\n")
    assert close == b"Connection: close" and encoding == b"Accept-Encoding: identity"
    method, target, version = request.decode("ascii").split()
    assert method == "GET" and version == "HTTP/1.1"
    host = authority.decode("ascii").removeprefix("Host: ")
    assert host in {vimeo_api.DOWNLOAD_HOST, vimeo_api.CDN_HOST}
    cdn = host == vimeo_api.CDN_HOST
    path = target.split("?", 1)[0]
    mode = next(
        name
        for name, video_id in vimeo_api.IDS.items()
        if path in {f"/signed/{video_id}.mp4", f"/asset/{video_id}.mp4"}
    )
    routes = vimeo_api.policy(vimeo_api.IDS[mode])
    assert target == vimeo_api.signed_target(routes.cdn if cdn else routes.download, cdn=cdn)
    record_http_role("cdn" if cdn else "body")
    location = f"https://{routes.cdn.hostname}{vimeo_api.signed_target(routes.cdn, cdn=True)}"
    if not cdn:
        if mode == "vimeo-api-other-cdn":
            location = location.replace(routes.cdn.hostname, "unrelated.fetch.test")
        elif mode == "vimeo-api-redirect-path":
            location = location.replace(".mp4", "-other.mp4")
        elif mode == "vimeo-api-redirect-query":
            location += "&extra=1"
        writer.write(redirect(location))
    elif mode == "vimeo-api-redirect-again":
        writer.write(redirect(location))
    elif mode in {"vimeo-api-cancel", "vimeo-api-watchdog"}:
        await stalled(reader, writer)
    else:
        writer.write(
            reply(BODY + b"x" if mode == "vimeo-api-media-limit" else MP4_FIXTURE.read_bytes())
        )


async def https(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        headers = await reader.readuntil(b"\r\n\r\n")
        request = headers.split(b"\r\n", 1)[0]
        if request.startswith(b"GET /media/eval-"):
            await evaluation(headers, reader, writer)
        elif request.startswith(b"GET /videos/"):
            writer.write(vimeo_download(headers))
        elif request.startswith((b"GET /signed/", b"GET /asset/")):
            await signed_vimeo_media(headers, reader, writer)
        elif request == b"GET /media/slow HTTP/1.1":
            await stalled(reader, writer)
        elif request == b"GET /media/large HTTP/1.1":
            writer.write(reply(BODY))
        elif b"Host: one.fetch.test\r\n" in headers:
            writer.write(
                b"HTTP/1.1 302 Found\r\nContent-Length: 0\r\n"
                b"Location: https://two.fetch.test/media/one\r\n\r\n"
            )
        else:
            writer.write(reply(BODY))
        await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()


async def unrelated(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        writer.write(b"live")
        await writer.drain()
    finally:
        writer.close()


class Echo(asyncio.DatagramProtocol):
    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        if data == b"synthetic":
            self.transport.sendto(data, addr)


async def serve(mode: str) -> None:
    if mode in {"tls", "vimeo-api"}:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain("/tls/server.pem", "/tls/server.key")
        if mode == "vimeo-api":
            # The API fixture holds the tmpfs mount for the whole suite.
            fd = os.open(vimeo_api.SECRET, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o400)
            with os.fdopen(fd, "wb") as secret:
                secret.write(b"uvibe-test-token-" + secrets.token_hex(24).encode())
            hosts = ("172.30.248.7",)
            handler = signed_vimeo_metadata
        else:
            hosts = ("172.30.248.3", "fd42:7576:6962:65::4")
            handler = https
    else:
        context = None
        hosts = ("172.30.248.6", "fd42:7576:6962:65::6")
        handler = unrelated
    udp = []
    loop = asyncio.get_running_loop()
    if context is None:
        for host in hosts:
            transport, _ = await loop.create_datagram_endpoint(Echo, local_addr=(host, 53))
            udp.append(transport)
    try:
        async with await asyncio.start_server(handler, hosts, 443, ssl=context, limit=8192):
            (EVENTS / f"{mode}-ready").touch()
            await asyncio.Future()
    finally:
        for transport in udp:
            transport.close()


def positive_control() -> None:
    for ip in ("172.30.248.6", "fd42:7576:6962:65::6"):
        with socket.create_connection((ip, 443), timeout=2) as conn:
            assert conn.recv(4) == b"live"
        family = socket.AF_INET6 if ":" in ip else socket.AF_INET
        with socket.socket(family, socket.SOCK_DGRAM) as conn:
            conn.settimeout(2)
            conn.sendto(b"synthetic", (ip, 53))
            assert conn.recv(9) == b"synthetic"
    with socket.create_connection(("172.30.248.5", 5432), timeout=2):
        pass


if __name__ == "__main__":
    if sys.argv[1] == "positive":
        positive_control()
    else:
        asyncio.run(serve(sys.argv[1]))
