"""Disposable TLS and unrelated TCP/UDP listeners for the local Docker verification."""

import asyncio
import socket
import ssl
import sys
from pathlib import Path

BODY = bytes(range(256)) * 256
EVENTS = Path("/events")


def reply(body: bytes) -> bytes:
    return f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body


async def https(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        headers = await reader.readuntil(b"\r\n\r\n")
        request = headers.split(b"\r\n", 1)[0]
        if request == b"GET /media/slow HTTP/1.1":
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nx")
            await writer.drain()
            (EVENTS / "http-started").touch()
            try:
                assert await asyncio.wait_for(reader.read(1), 8) == b""
            finally:
                (EVENTS / "http-closed").touch()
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
    if mode != "tls":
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
