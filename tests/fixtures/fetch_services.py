"""Disposable TLS and unrelated TCP/UDP listeners for the local Docker verification."""

import asyncio
import json
import socket
import ssl
import sys
import wave
from io import BytesIO
from pathlib import Path

BODY = bytes(range(256)) * 256
EVENTS = Path("/events")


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


def record_http_role(role: str) -> None:
    with (EVENTS / f"http-{role}").open("ab") as evidence:
        evidence.write(b"x")


async def https(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        headers = await reader.readuntil(b"\r\n\r\n")
        request = headers.split(b"\r\n", 1)[0]
        if request.startswith(b"GET /media/eval-"):
            await evaluation(headers, reader, writer)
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
    if mode == "tls":
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain("/tls/server.pem", "/tls/server.key")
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
